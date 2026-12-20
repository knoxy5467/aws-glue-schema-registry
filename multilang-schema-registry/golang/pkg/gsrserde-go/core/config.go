package gsrserde

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsmiddleware "github.com/aws/aws-sdk-go-v2/aws/middleware"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	smithy "github.com/aws/smithy-go"
	smithymiddleware "github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	hambaavro "github.com/hamba/avro/v2"
)

// Config-key constants — string-identical to Java
// common/src/main/java/com/amazonaws/services/schemaregistry/utils/AWSSchemaRegistryConstants.java
// so Go callers can populate the configMap with the same names Java callers do.
const (
	ConfigKeyRegion                    = "region"
	ConfigKeyEndpoint                  = "endpoint"
	ConfigKeyProxyURL                  = "proxyUrl"
	ConfigKeyRegistryName              = "registry.name"
	ConfigKeyCompatibility             = "compatibility"
	ConfigKeyDescription               = "description"
	ConfigKeySchemaAutoRegistration    = "schemaAutoRegistrationEnabled"
	ConfigKeyCompressionType           = "compression"
	ConfigKeyCacheTTLMillis            = "timeToLiveMillis"
	ConfigKeyCacheSize                 = "cacheSize"
	ConfigKeyAvroRecordType            = "avroRecordType"
	ConfigKeyProtobufMessageType       = "protobufMessageType"
	ConfigKeyTagsPrefix                = "tags."
	ConfigKeyMetadataPrefix            = "metadata."
	ConfigKeyUserAgentApp              = "userAgentApp"
	ConfigKeyAssumeRoleArn             = "assumeRoleArn"
	ConfigKeyAssumeRoleSessionName     = "assumeRoleSessionName"
	ConfigKeyAvroReaderSchema          = "avroReaderSchema"
	ConfigKeySchemaNameGenerationClass = "schemaNameGenerationClass"
	ConfigKeyJSONSchemaDefaultDraft    = "jsonSchemaDefaultDraft"
	ConfigKeyMaxDecompressedBytes      = "maxDecompressedBytes"

	// TransportMetadataKey is Java's TRANSPORT_METADATA_KEY. The encoder always puts
	// it with the transport name, even an empty one, as Java does.
	TransportMetadataKey = "x-amz-meta-transport"

	// Defaults — Java
	// common/src/main/java/com/amazonaws/services/schemaregistry/utils/AWSSchemaRegistryConstants.java
	DefaultRegistryName      = "default-registry"
	DefaultCompatibility     = "BACKWARD"
	DefaultCompressionType   = "NONE"
	DefaultCacheTTLMillis    = int64(24 * 60 * 60 * 1000) // 24 hours
	DefaultCacheSize         = 200
	DefaultAssumeRoleSession = "aws-glue-schema-registry-go"
	// DefaultUserAgentApp is Java's userAgentApp default, used when the
	// userAgentApp key is absent.
	DefaultUserAgentApp = "default"
)

// Config holds the parsed configuration for the GSR Go client.
//
// Java reference: GlueSchemaRegistryConfiguration.java.
//
// Fields AvroRecordType and ProtobufMessageType are validated at parse time
// (LoadConfigFromMap) and held here for consumption by the format-layer
// deserializers. Invalid enum values are rejected with
// ErrInvalidAvroRecordType / ErrInvalidProtobufMessageType respectively,
// mirroring Java's config-constructor throw.
//
// Note: Config has no SecondaryDeserializer field. The "secondaryDeserializer"
// key only sets the secdeser flag of the user-agent token.
type Config struct {
	AWSConfig                     aws.Config
	Region                        string
	Endpoint                      string
	ProxyURL                      string
	RegistryName                  string
	Compatibility                 string
	Description                   string
	SchemaAutoRegistrationEnabled bool
	CompressionType               string
	TimeToLiveMillis              int64
	CacheSize                     int
	// MaxDecompressedBytes caps the output of one inflate. It is positive.
	MaxDecompressedBytes int

	AvroRecordType      string
	AvroReaderSchema    string
	ProtobufMessageType string
	UserAgentApp        string
	// EffectiveUserAgentApp is the value the User-Agent carries: UserAgentApp, or
	// DefaultUserAgentApp when that is empty.
	EffectiveUserAgentApp string
	AssumeRoleArn         string
	// AssumeRoleSessionName is the session name given to AssumeRole: the
	// key, or DefaultAssumeRoleSession when an ARN is set without it.
	// Without an ARN it is the raw key value.
	AssumeRoleSessionName     string
	SchemaNameGenerationClass string

	Tags     map[string]string
	Metadata map[string]string
}

// ClientOption changes how the Glue client is built.
type ClientOption func(*clientOptions)

type clientOptions struct {
	credentials aws.CredentialsProvider
	httpClient  aws.HTTPClient
	glueClient  GlueClient
}

func newClientOptions(opts []ClientOption) clientOptions {
	var options clientOptions
	for _, opt := range opts {
		opt(&options)
	}
	return options
}

// WithCredentialsProvider signs with p, as the Java constructors that take an
// AwsCredentialsProvider do. With assumeRoleArn set, p signs the AssumeRole call.
func WithCredentialsProvider(p aws.CredentialsProvider) ClientOption {
	return func(o *clientOptions) { o.credentials = p }
}

// WithHTTPClient makes the Glue client send its requests through c instead of
// the SDK transport. It is the Go form of the Java httpClientBuilder. The
// proxyUrl key is ignored then, as in Java, because c owns the transport.
func WithHTTPClient(c aws.HTTPClient) ClientOption {
	return func(o *clientOptions) { o.httpClient = c }
}

// WithGlueClient makes the encoder or decoder call c instead of a Glue client
// of its own. The configuration still supplies the other keys, and Close still
// gates the calls. LoadConfigFromMap ignores it.
func WithGlueClient(c GlueClient) ClientOption {
	return func(o *clientOptions) { o.glueClient = c }
}

// newGlueClient returns the injected Glue client, or builds one from the
// configuration. Java builds the region with Region.of, which rejects an empty
// name, and it does so only when it builds its own client. An injected client
// bypasses it.
func newGlueClient(config *Config, injected GlueClient) (GlueClient, error) {
	if injected != nil {
		return injected, nil
	}
	if config.AWSConfig.Region == "" {
		return nil, fmt.Errorf("%w: the %q key is empty", ErrMissingRegion, ConfigKeyRegion)
	}
	return glue.NewFromConfig(config.AWSConfig), nil
}

// LoadConfigFromMap parses a Java-style configMap, with Java's defaults. The
// tags.<key> and metadata.<key> keys fill the Tags and Metadata maps.
func LoadConfigFromMap(configMap map[string]string, opts ...ClientOption) (*Config, error) {
	options := newClientOptions(opts)
	// The region is passed only when the `region` key is set. Otherwise the
	// SDK resolves it from AWS_REGION, AWS_DEFAULT_REGION and the shared
	// config, then instance metadata, as Java's region provider chain does.
	loadOpts := []func(*config.LoadOptions) error{
		config.WithRetryer(func() aws.Retryer { return newGlueRetryer(rand.Float64) }),
	}
	// Java tests that the key is present, not that its value is non-empty.
	// A present but empty `region` is therefore the region, and no provider
	// is asked. The Glue client rejects it when it is built, as Region.of does.
	regionValue, regionKeySet := configMap[ConfigKeyRegion]
	switch {
	case regionValue != "":
		loadOpts = append(loadOpts, config.WithRegion(regionValue))
	case !regionKeySet:
		loadOpts = append(loadOpts, config.WithEC2IMDSRegion())
	}
	if options.credentials != nil {
		loadOpts = append(loadOpts, config.WithCredentialsProvider(options.credentials))
	}
	// User-Agent middleware is ALWAYS-ON, mirroring Java which always installs
	// the GSR user-agent under `userAgentApp` with default `"default"`. Raw
	// configMap value (empty when absent) is preserved on Config.UserAgentApp
	// so callers can tell a default from an explicit value. The resolved value used by the middleware lives on
	// Config.EffectiveUserAgentApp.
	//
	// AddUserAgentKeyValue is used instead of AddUserAgentKey because the
	// SDK's key-only helper sanitizes the `/` separator (RFC 7230 token
	// rules), producing "glue-schema-registry-go-default". The key/value
	// helper preserves the `/` (`key + "/" + value`) so the emitted header
	// is "glue-schema-registry-go/<effective>" — wire-format parity with
	// Java which stamps "aws-glue-schema-registry-java/<app>".
	effectiveUserAgent := configMap[ConfigKeyUserAgentApp]
	if effectiveUserAgent == "" {
		effectiveUserAgent = DefaultUserAgentApp
	}
	loadOpts = append(loadOpts, config.WithAPIOptions([]func(*smithymiddleware.Stack) error{
		awsmiddleware.AddUserAgentKeyValue("glue-schema-registry-go", effectiveUserAgent),
		addUserAgentToken(javaTelemetryToken(configMap, effectiveUserAgent)),
	}))
	if options.httpClient != nil {
		loadOpts = append(loadOpts, config.WithHTTPClient(options.httpClient))
	} else if proxy := configMap[ConfigKeyProxyURL]; proxy != "" {
		proxyURL, err := parseAbsoluteURL(proxy)
		if err != nil {
			return nil, fmt.Errorf("%w: %q: %w", ErrInvalidProxyURL, proxy, err)
		}
		// Keep the SDK transport defaults and override only the proxy.
		client := awshttp.NewBuildableClient().WithTransportOptions(func(tr *http.Transport) {
			tr.Proxy = http.ProxyURL(proxyURL)
		})
		loadOpts = append(loadOpts, config.WithHTTPClient(client))
	}

	cfg, err := config.LoadDefaultConfig(context.Background(), loadOpts...)
	var opErr *smithy.OperationError
	if errors.As(err, &opErr) && opErr.ServiceID == "ec2imds" {
		// The instance metadata lookup is the last region source. Its
		// failure means that no source supplied a region.
		return nil, fmt.Errorf("%w: set the %q key, AWS_REGION or the shared config: %w", ErrMissingRegion, ConfigKeyRegion, err)
	}
	if err != nil {
		return nil, err
	}
	if regionKeySet && regionValue == "" {
		cfg.Region = ""
	} else if cfg.Region == "" {
		return nil, fmt.Errorf("%w: set the %q key, AWS_REGION or the shared config", ErrMissingRegion, ConfigKeyRegion)
	}
	region := cfg.Region

	// One resolved name reaches both AssumeRole and Config.AssumeRoleSessionName.
	resolvedSession := configMap[ConfigKeyAssumeRoleSessionName]
	if resolvedSession == "" && configMap[ConfigKeyAssumeRoleArn] != "" {
		resolvedSession = DefaultAssumeRoleSession
	}

	// AssumeRole wrap, mirroring Java GlueSchemaRegistryConfiguration's
	// optional STS credential chain.
	if arn := configMap[ConfigKeyAssumeRoleArn]; arn != "" {
		stsClient := sts.NewFromConfig(cfg)
		cfg.Credentials = aws.NewCredentialsCache(stscreds.NewAssumeRoleProvider(stsClient, arn, func(o *stscreds.AssumeRoleOptions) {
			o.RoleSessionName = resolvedSession
		}))
	}

	// Endpoint override applies to the Glue client through the SDK's base
	// endpoint, mirroring Java's endpointOverride. It must be an absolute URL.
	endpoint := configMap[ConfigKeyEndpoint]
	if endpoint != "" {
		if _, err := parseAbsoluteURL(endpoint); err != nil {
			return nil, fmt.Errorf("%w: %q: %w", ErrInvalidEndpoint, endpoint, err)
		}
		cfg.BaseEndpoint = aws.String(endpoint)
	}

	registryName := DefaultRegistryName
	if v := configMap[ConfigKeyRegistryName]; v != "" {
		registryName = v
	}

	compatibility := DefaultCompatibility
	if v, ok := configMap[ConfigKeyCompatibility]; ok {
		// Java upper-cases the value before looking it up, so "backward" and
		// "Full_All" are accepted and stored as BACKWARD and FULL_ALL. An empty
		// value is present, so it reaches the lookup and is rejected.
		compatibility = strings.ToUpper(v)
		if err := validateCompatibility(compatibility); err != nil {
			return nil, err
		}
	}

	compressionType := DefaultCompressionType
	// Java tests that the key is present, not that its value is non-empty, so
	// a present but empty value reaches the validator and is rejected. Only
	// an absent key falls through to DefaultCompressionType.
	if v, ok := configMap[ConfigKeyCompressionType]; ok {
		if err := validateCompressionType(v); err != nil {
			return nil, err
		}
		compressionType = v
	}

	autoRegister := false
	if v := configMap[ConfigKeySchemaAutoRegistration]; v != "" {
		autoRegister = parseBool(v)
	}

	// Java parses the value whenever the key is present, so an empty value
	// fails to parse. The cache builder then rejects a time to live of zero
	// or less, because refreshAfterWrite needs a positive duration.
	ttl := DefaultCacheTTLMillis
	if v, ok := configMap[ConfigKeyCacheTTLMillis]; ok {
		parsed, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("%w: %q", ErrInvalidCacheTTL, v)
		}
		if parsed <= 0 {
			return nil, fmt.Errorf("%w: %q (want a positive number of milliseconds)", ErrInvalidCacheTTL, v)
		}
		ttl = parsed
	}

	// A size of zero is kept. It turns the schema cache off, as maximumSize(0)
	// does in Java. A negative size is rejected, as maximumSize rejects it.
	cacheSize := DefaultCacheSize
	if v, ok := configMap[ConfigKeyCacheSize]; ok {
		parsed, err := strconv.Atoi(v)
		if err != nil {
			return nil, fmt.Errorf("%w: %q", ErrInvalidCacheSize, v)
		}
		if parsed < 0 {
			return nil, fmt.Errorf("%w: %q (want zero or more)", ErrInvalidCacheSize, v)
		}
		cacheSize = parsed
	}

	// The inflate cap defaults to 64 MiB. A present value must be a positive
	// integer below the largest int. The reader allows one byte more than the
	// cap to detect an overrun. An empty value is present and fails.
	maxDecompressed := maxDecompressedSize
	if v, ok := configMap[ConfigKeyMaxDecompressedBytes]; ok {
		parsed, err := strconv.Atoi(v)
		if err != nil || parsed <= 0 || parsed == math.MaxInt {
			return nil, fmt.Errorf("%w: %q (want a positive integer below %d)", ErrInvalidMaxDecompressedBytes, v, math.MaxInt)
		}
		maxDecompressed = parsed
	}

	// Validate avroRecordType enum at config-construction time, mirroring
	// Java's valueOf. A present empty value is rejected; an absent key keeps
	// the default.
	avroRecordType, ok := configMap[ConfigKeyAvroRecordType]
	if ok {
		if err := validateAvroRecordType(avroRecordType); err != nil {
			return nil, err
		}
	}

	// Validate protobufMessageType enum the same way.
	protobufMessageType, ok := configMap[ConfigKeyProtobufMessageType]
	if ok {
		if err := validateProtobufMessageType(protobufMessageType); err != nil {
			return nil, err
		}
	}

	// The JSON serializer reads jsonSchemaDefaultDraft. A bad value fails here,
	// whatever the data format, as the other enum keys do. An empty value is
	// present and fails.
	if v, ok := configMap[ConfigKeyJSONSchemaDefaultDraft]; ok {
		if err := validateJSONSchemaDraft(v); err != nil {
			return nil, err
		}
	}

	// Validate avroReaderSchema at config-construction time: if non-empty, the
	// value must be parseable as valid Avro JSON. Fail fast with a typed
	// sentinel error so callers get a clear diagnostic rather than a cryptic
	// runtime failure inside the decode path.
	avroReaderSchema := configMap[ConfigKeyAvroReaderSchema]
	if avroReaderSchema != "" {
		if err := validateAvroReaderSchema(avroReaderSchema); err != nil {
			return nil, err
		}
	}

	// Synthesize the default description after the region and registry name are
	// resolved. Both segments then reflect the resolved values: the region from
	// the provider chain, and the registry name after its default. They do not
	// reflect the raw configMap values. This mirrors
	// GlueSchemaRegistryConfiguration.buildDescriptionFromProperties. The prefix
	// "DEFAULT-DESCRIPTION" is exact, with no casing change. A description key
	// that is present is used as it is, even when it is empty, as in Java.
	description, descriptionSet := configMap[ConfigKeyDescription]
	if !descriptionSet {
		description = fmt.Sprintf("DEFAULT-DESCRIPTION-%s-%s", region, registryName)
	}

	return &Config{
		AWSConfig:                     cfg,
		Region:                        region,
		Endpoint:                      endpoint,
		ProxyURL:                      configMap[ConfigKeyProxyURL],
		RegistryName:                  registryName,
		Compatibility:                 compatibility,
		Description:                   description,
		SchemaAutoRegistrationEnabled: autoRegister,
		CompressionType:               compressionType,
		TimeToLiveMillis:              ttl,
		CacheSize:                     cacheSize,
		MaxDecompressedBytes:          maxDecompressed,

		AvroRecordType:            avroRecordType,
		AvroReaderSchema:          avroReaderSchema,
		ProtobufMessageType:       protobufMessageType,
		UserAgentApp:              configMap[ConfigKeyUserAgentApp],
		EffectiveUserAgentApp:     effectiveUserAgent,
		AssumeRoleArn:             configMap[ConfigKeyAssumeRoleArn],
		AssumeRoleSessionName:     resolvedSession,
		SchemaNameGenerationClass: configMap[ConfigKeySchemaNameGenerationClass],

		Tags:     collectPrefixedMap(configMap, ConfigKeyTagsPrefix),
		Metadata: collectPrefixedMap(configMap, ConfigKeyMetadataPrefix),
	}, nil
}

// javaLibraryVersion is the Java release whose behavior this client follows. The
// Java telemetry token ends with it.
const javaLibraryVersion = "3.0.1"

// secondaryDeserializerKey is the Java key that names a secondary
// deserializer. A value makes the telemetry token report secdeser/1.
const secondaryDeserializerKey = "secondaryDeserializer"

// javaTelemetryToken builds the token that the Java client adds to every Glue
// request. It is autoreg/<0|1>:compress/<0|1>:secdeser/<0|1>:app/<app>,
// followed by a slash and the library version.
func javaTelemetryToken(configMap map[string]string, app string) string {
	flag := func(on bool) string {
		if on {
			return "1"
		}
		return "0"
	}
	return fmt.Sprintf("autoreg/%s:compress/%s:secdeser/%s:app/%s/%s",
		flag(parseBool(configMap[ConfigKeySchemaAutoRegistration])),
		flag(strings.EqualFold(configMap[ConfigKeyCompressionType], "ZLIB")),
		flag(configMap[secondaryDeserializerKey] != ""),
		strings.Map(headerSafe, app),
		javaLibraryVersion)
}

// headerSafe keeps printable ASCII, which is what a header value may carry
// without quoting, and maps every other rune to an underscore.
func headerSafe(r rune) rune {
	if r < 0x21 || r > 0x7e {
		return '_'
	}
	return r
}

// addUserAgentToken appends token to the User-Agent header. The SDK helpers
// replace the colon and slash characters that the token needs.
func addUserAgentToken(token string) func(*smithymiddleware.Stack) error {
	mw := smithymiddleware.BuildMiddlewareFunc("GSRJavaTelemetryUserAgent",
		func(ctx context.Context, in smithymiddleware.BuildInput, next smithymiddleware.BuildHandler) (smithymiddleware.BuildOutput, smithymiddleware.Metadata, error) {
			if req, ok := in.Request.(*smithyhttp.Request); ok {
				req.Header.Set("User-Agent", strings.TrimSpace(req.Header.Get("User-Agent")+" "+token))
			}
			return next.HandleBuild(ctx, in)
		})
	return func(stack *smithymiddleware.Stack) error {
		return stack.Build.Add(mw, smithymiddleware.After)
	}
}

// parseBool accepts the same lenient truthy/falsy strings Java's
// Boolean.parseBoolean does: only "true" (case-insensitive) is true.
func parseBool(s string) bool {
	return strings.EqualFold(s, "true")
}

// collectPrefixedMap extracts keys with the given prefix into a sub-map
// keyed by the stripped suffix. Used for tags.<key> and metadata.<key>.
func collectPrefixedMap(configMap map[string]string, prefix string) map[string]string {
	out := make(map[string]string)
	for k, v := range configMap {
		if strings.HasPrefix(k, prefix) {
			out[strings.TrimPrefix(k, prefix)] = v
		}
	}
	return out
}

// validCompressionTypes is the set Java's
// AWSSchemaRegistryConstants.COMPRESSION enum accepts.
var validCompressionTypes = map[string]struct{}{
	"NONE": {},
	"ZLIB": {},
}

// validateCompressionType rejects values outside the Java enum. The check is
// case-insensitive on the upper-case-normalized value to match Java's
// COMPRESSION.valueOf-after-toUpperCase shape, but the stored field preserves
// the caller's casing. Empty input is rejected like any other value outside
// the enum.
func validateCompressionType(value string) error {
	if _, ok := validCompressionTypes[strings.ToUpper(value)]; !ok {
		return fmt.Errorf("%w: %q (want one of NONE, ZLIB)", ErrInvalidCompressionType, value)
	}
	return nil
}

// validAvroRecordTypes is the case-exact set Java's AvroRecordType enum emits
// via AvroRecordType.valueOf. Case-exact per Java: "GENERIC_RECORD" and
// "SPECIFIC_RECORD" are valid; lowercase or alternate forms are not.
var validAvroRecordTypes = map[string]struct{}{
	"GENERIC_RECORD":  {},
	"SPECIFIC_RECORD": {},
}

// validateAvroRecordType rejects values outside the Java AvroRecordType enum.
// The match is CASE-EXACT — lowercase variants and typos MUST be rejected.
// The caller invokes it only for a present key, so an empty value is rejected.
func validateAvroRecordType(value string) error {
	if _, ok := validAvroRecordTypes[value]; !ok {
		return fmt.Errorf("%w: %q (want one of GENERIC_RECORD, SPECIFIC_RECORD)", ErrInvalidAvroRecordType, value)
	}
	return nil
}

// validProtobufMessageTypes is the case-exact set Java's ProtobufMessageType
// enum emits. Case-exact per Java: "POJO" and "DYNAMIC_MESSAGE" are valid.
var validProtobufMessageTypes = map[string]struct{}{
	"POJO":            {},
	"DYNAMIC_MESSAGE": {},
}

// validateProtobufMessageType rejects values outside the Java
// ProtobufMessageType enum. CASE-EXACT — lowercase variants and typos MUST
// be rejected. As above, an empty present value is rejected.
func validateProtobufMessageType(value string) error {
	if _, ok := validProtobufMessageTypes[value]; !ok {
		return fmt.Errorf("%w: %q (want one of POJO, DYNAMIC_MESSAGE)", ErrInvalidProtobufMessageType, value)
	}
	return nil
}

// validJSONSchemaDrafts are the values of jsonSchemaDefaultDraft.
var validJSONSchemaDrafts = map[string]struct{}{
	"4": {}, "6": {}, "7": {}, "2019-09": {}, "2020-12": {},
}

func validateJSONSchemaDraft(value string) error {
	if _, ok := validJSONSchemaDrafts[value]; !ok {
		return fmt.Errorf("%w: %q (want one of 4, 6, 7, 2019-09, 2020-12)", ErrInvalidJSONSchemaDraft, value)
	}
	return nil
}

// validCompatibilities is the set (in upper case) Java's
// software.amazon.awssdk.services.glue.model.Compatibility enum emits via
// knownValues(); see GlueSchemaRegistryConfiguration.validateAndSetCompatibility.
var validCompatibilities = map[string]struct{}{
	"NONE":         {},
	"DISABLED":     {},
	"BACKWARD":     {},
	"BACKWARD_ALL": {},
	"FORWARD":      {},
	"FORWARD_ALL":  {},
	"FULL":         {},
	"FULL_ALL":     {},
}

// validateCompatibility rejects values not in the Java enum set. The caller
// upper-cases the configured value first, as Java does, so lowercase variants
// like "backward" are accepted; typos like "FORWARDS" are still rejected.
func validateCompatibility(value string) error {
	if _, ok := validCompatibilities[value]; !ok {
		return fmt.Errorf("%w: %q", ErrInvalidCompatibility, value)
	}
	return nil
}

// validateAvroReaderSchema rejects a non-empty avroReaderSchema value that
// cannot be parsed as valid Avro JSON by hamba/avro/v2.Parse. The check is
// performed at LoadConfigFromMap time so callers get a clear config-time
// error (ErrInvalidAvroReaderSchema) rather than a cryptic runtime failure
// inside the decode path.
func validateAvroReaderSchema(value string) error {
	if _, err := hambaavro.Parse(value); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidAvroReaderSchema, err)
	}
	return nil
}

// parseAbsoluteURL parses raw and requires a scheme and a host.
func parseAbsoluteURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, err
	}
	if u.Scheme == "" || u.Host == "" {
		return nil, fmt.Errorf("must be an absolute URL with a scheme and a host")
	}
	return u, nil
}

// Retry settings as in Java: one call plus three retries.
const (
	glueRetryMaxAttempts = 4
	glueRetryBaseDelay   = 200 * time.Millisecond
	glueRetryMaxDelay    = 20 * time.Second
)

// concurrentModificationCode is a Glue error code that Java retries.
const concurrentModificationCode = "ConcurrentModificationException"

// newGlueRetryer returns the standard retryer with four attempts, the
// concurrent-modification code retryable and equal-jitter backoff. rnd
// supplies the jitter values in [0, 1).
func newGlueRetryer(rnd func() float64) aws.Retryer {
	return retry.NewStandard(func(o *retry.StandardOptions) {
		o.MaxAttempts = glueRetryMaxAttempts
		o.Retryables = append(append([]retry.IsErrorRetryable{}, o.Retryables...),
			retry.RetryableErrorCode{Codes: map[string]struct{}{concurrentModificationCode: {}}})
		o.Backoff = &equalJitterBackoff{rand: rnd}
	})
}

// equalJitterBackoff mirrors Java's EqualJitterBackoffStrategy. The delay for
// retry n is ceil/2 + rand*ceil/2, where ceil is min(20 s, 200 ms * 2^n).
type equalJitterBackoff struct {
	rand func() float64
}

// BackoffDelay takes the 1-based number of the attempt that just failed.
func (b *equalJitterBackoff) BackoffDelay(attempt int, _ error) (time.Duration, error) {
	n := attempt - 1
	if n < 0 {
		n = 0
	}
	ceil := math.Min(float64(glueRetryMaxDelay), float64(glueRetryBaseDelay)*math.Pow(2, float64(n)))
	half := ceil / 2
	return time.Duration(half + b.rand()*half), nil
}
