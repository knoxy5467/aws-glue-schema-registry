package gsrserde

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"testing"

	awsmiddleware "github.com/aws/aws-sdk-go-v2/aws/middleware"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	smithymiddleware "github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestLoadConfigFromMapDefaults locks down the defaults Java applies when no
// config keys are present. Anchored to
// common/src/main/java/com/amazonaws/services/schemaregistry/common/configs/GlueSchemaRegistryConfiguration.java
// and AWSSchemaRegistryConstants.java.
func TestLoadConfigFromMapDefaults(t *testing.T) {
	useTestRegion(t)
	cfg, err := LoadConfigFromMap(map[string]string{})
	require.NoError(t, err)

	assert.Equal(t, DefaultRegistryName, cfg.RegistryName)
	assert.Equal(t, DefaultCompatibility, cfg.Compatibility)
	assert.Equal(t, DefaultCompressionType, cfg.CompressionType)
	assert.Equal(t, DefaultCacheTTLMillis, cfg.TimeToLiveMillis)
	assert.Equal(t, DefaultCacheSize, cfg.CacheSize)
	assert.False(t, cfg.SchemaAutoRegistrationEnabled)
	// The description is built from the resolved region and registry name.
	assert.Equal(t, "DEFAULT-DESCRIPTION-us-east-1-default-registry", cfg.Description)
	assert.Empty(t, cfg.Endpoint)
	assert.Empty(t, cfg.ProxyURL)
	assert.Empty(t, cfg.UserAgentApp)
	assert.Empty(t, cfg.AssumeRoleArn)
	assert.Empty(t, cfg.AvroRecordType)
	assert.Empty(t, cfg.ProtobufMessageType)
	assert.Empty(t, cfg.Tags)
	assert.Empty(t, cfg.Metadata)
}

// cfgMap builds a config map from key and value pairs.
func cfgMap(pairs ...string) map[string]string {
	m := map[string]string{}
	for i := 0; i+1 < len(pairs); i += 2 {
		m[pairs[i]] = pairs[i+1]
	}
	return m
}

const validReaderSchema = `{"type":"record","name":"Reader","fields":[{"name":"id","type":"string"}]}`

// configAcceptRow is one accepted input. check holds the side effects that
// the old per-key tests asserted. A nil check means "loads without error".
type configAcceptRow struct {
	name  string
	in    map[string]string
	check func(t *testing.T, cfg *Config)
}

// proxyOf returns the proxy that the configured transport picks for a request.
func proxyOf(t *testing.T, cfg *Config) *url.URL {
	t.Helper()
	client, ok := cfg.AWSConfig.HTTPClient.(*awshttp.BuildableClient)
	require.True(t, ok, "want *awshttp.BuildableClient, got %T", cfg.AWSConfig.HTTPClient)
	proxy := client.GetTransport().Proxy
	require.NotNil(t, proxy, "no proxy installed")
	got, err := proxy(&http.Request{URL: &url.URL{Scheme: "https", Host: "glue.us-east-1.amazonaws.com"}})
	require.NoError(t, err)
	require.NotNil(t, got)
	return got
}

// configAcceptRows returns the accepted-value table. The key audit reads the
// same rows, so each key needs a row here.
func configAcceptRows() []configAcceptRow {
	rows := []configAcceptRow{
		{"region=us-east-2", cfgMap(ConfigKeyRegion, "us-east-2"), func(t *testing.T, c *Config) {
			assert.Equal(t, "us-east-2", c.Region)
			assert.Equal(t, "us-east-2", c.AWSConfig.Region)
		}},
		{"endpoint=glue.local", cfgMap(ConfigKeyEndpoint, "https://glue.local"), func(t *testing.T, c *Config) {
			assert.Equal(t, "https://glue.local", c.Endpoint)
			require.NotNil(t, c.AWSConfig.BaseEndpoint)
			assert.Equal(t, "https://glue.local", *c.AWSConfig.BaseEndpoint)
		}},
		{"proxyUrl=proxy.local", cfgMap(ConfigKeyProxyURL, "http://proxy.local:8888"), func(t *testing.T, c *Config) {
			assert.Equal(t, "http://proxy.local:8888", c.ProxyURL)
		}},
		{"registry.name=my-registry", cfgMap(ConfigKeyRegistryName, "my-registry"), func(t *testing.T, c *Config) {
			assert.Equal(t, "my-registry", c.RegistryName)
		}},
		{"compatibility=FULL_ALL", cfgMap(ConfigKeyCompatibility, "FULL_ALL"), func(t *testing.T, c *Config) {
			assert.Equal(t, "FULL_ALL", c.Compatibility)
		}},
		{"compatibility=backward", cfgMap(ConfigKeyCompatibility, "backward"), func(t *testing.T, c *Config) {
			assert.Equal(t, "BACKWARD", c.Compatibility)
		}},
		{"compatibility=Full_All", cfgMap(ConfigKeyCompatibility, "Full_All"), func(t *testing.T, c *Config) {
			assert.Equal(t, "FULL_ALL", c.Compatibility)
		}},
		{"description=go-canary", cfgMap(ConfigKeyDescription, "go canary"), func(t *testing.T, c *Config) {
			assert.Equal(t, "go canary", c.Description)
		}},
		{"compression=ZLIB", cfgMap(ConfigKeyCompressionType, "ZLIB"), func(t *testing.T, c *Config) {
			assert.Equal(t, "ZLIB", c.CompressionType)
		}},
		{"compression=zlib", cfgMap(ConfigKeyCompressionType, "zlib"), func(t *testing.T, c *Config) {
			assert.Equal(t, "zlib", c.CompressionType, "the caller's casing is kept")
		}},
		{"compression=NONE", cfgMap(ConfigKeyCompressionType, "NONE"), func(t *testing.T, c *Config) {
			assert.Equal(t, "NONE", c.CompressionType)
		}},
		{"timeToLiveMillis=1234", cfgMap(ConfigKeyCacheTTLMillis, "1234"), func(t *testing.T, c *Config) {
			assert.Equal(t, int64(1234), c.TimeToLiveMillis)
		}},
		{"cacheSize=42", cfgMap(ConfigKeyCacheSize, "42"), func(t *testing.T, c *Config) {
			assert.Equal(t, 42, c.CacheSize)
		}},
		{"cacheSize=0", cfgMap(ConfigKeyCacheSize, "0"), func(t *testing.T, c *Config) {
			assert.Equal(t, 0, c.CacheSize, "zero is kept and turns the cache off")
		}},
		{"avroRecordType=GENERIC_RECORD", cfgMap(ConfigKeyAvroRecordType, "GENERIC_RECORD"), func(t *testing.T, c *Config) {
			assert.Equal(t, "GENERIC_RECORD", c.AvroRecordType)
		}},
		{"avroRecordType=SPECIFIC_RECORD", cfgMap(ConfigKeyAvroRecordType, "SPECIFIC_RECORD"), func(t *testing.T, c *Config) {
			assert.Equal(t, "SPECIFIC_RECORD", c.AvroRecordType)
		}},
		{"protobufMessageType=DYNAMIC_MESSAGE", cfgMap(ConfigKeyProtobufMessageType, "DYNAMIC_MESSAGE"), func(t *testing.T, c *Config) {
			assert.Equal(t, "DYNAMIC_MESSAGE", c.ProtobufMessageType)
		}},
		{"protobufMessageType=POJO", cfgMap(ConfigKeyProtobufMessageType, "POJO"), func(t *testing.T, c *Config) {
			assert.Equal(t, "POJO", c.ProtobufMessageType)
		}},
		{"avroReaderSchema=valid", cfgMap(ConfigKeyAvroReaderSchema, validReaderSchema), func(t *testing.T, c *Config) {
			assert.Equal(t, validReaderSchema, c.AvroReaderSchema)
		}},
		{"maxDecompressedBytes=1024", cfgMap(ConfigKeyMaxDecompressedBytes, "1024"), func(t *testing.T, c *Config) {
			assert.Equal(t, 1024, c.MaxDecompressedBytes)
		}},
		{"schemaNameGenerationClass=custom", cfgMap(ConfigKeySchemaNameGenerationClass, "com.example.MyStrategy"), func(t *testing.T, c *Config) {
			assert.Equal(t, "com.example.MyStrategy", c.SchemaNameGenerationClass)
		}},
		{"tags=two", cfgMap("tags.env", "beta", "tags.team", "schema-registry"), func(t *testing.T, c *Config) {
			assert.Equal(t, map[string]string{"env": "beta", "team": "schema-registry"}, c.Tags)
		}},
		{"metadata=two", cfgMap("metadata.commit", "abc123", "metadata.version", "1.0.0"), func(t *testing.T, c *Config) {
			assert.Equal(t, map[string]string{"commit": "abc123", "version": "1.0.0"}, c.Metadata)
		}},
		{"userAgentApp=my-service", cfgMap(ConfigKeyUserAgentApp, "my-service"), func(t *testing.T, c *Config) {
			assert.Equal(t, "my-service", c.UserAgentApp)
			assert.NotEmpty(t, c.AWSConfig.APIOptions)
		}},
		{"assumeRoleArn=with-session", cfgMap(ConfigKeyAssumeRoleArn, "arn:aws:iam::123456789012:role/go-test", ConfigKeyAssumeRoleSessionName, "session-1"), func(t *testing.T, c *Config) {
			assert.Equal(t, "arn:aws:iam::123456789012:role/go-test", c.AssumeRoleArn)
			assert.Equal(t, "session-1", c.AssumeRoleSessionName)
			assert.NotNil(t, c.AWSConfig.Credentials)
		}},
		{"assumeRoleArn=default-session", cfgMap(ConfigKeyAssumeRoleArn, "arn:aws:iam::123456789012:role/go-test"), func(t *testing.T, c *Config) {
			assert.Equal(t, "aws-glue-schema-registry-go", c.AssumeRoleSessionName, "the resolved name")
		}},
		{"secondaryDeserializer=set", cfgMap("secondaryDeserializer", "com.example.Foo"), func(t *testing.T, c *Config) {
			// The key has no Config field. It only turns on the secdeser flag
			// of the user-agent token that Java adds to every Glue request.
			assert.Contains(t, userAgentHeader(t, c), "autoreg/0:compress/0:secdeser/1:app/default/3.0.1")
		}},
		{"region=empty-key", cfgMap(ConfigKeyRegion, ""), func(t *testing.T, c *Config) {
			// Java stores the empty value as the region and takes no provider.
			assert.Empty(t, c.Region)
			assert.Empty(t, c.AWSConfig.Region)
			assert.Equal(t, "DEFAULT-DESCRIPTION--default-registry", c.Description)
		}},
		{"description=empty", cfgMap(ConfigKeyDescription, ""), func(t *testing.T, c *Config) {
			assert.Empty(t, c.Description, "Java sends the empty text as it is")
		}},
	}
	for _, v := range []string{"true", "TRUE", "True", "false", "FALSE", "yes", "1"} {
		want := strings.EqualFold(v, "true")
		rows = append(rows, configAcceptRow{"schemaAutoRegistrationEnabled=" + v, cfgMap(ConfigKeySchemaAutoRegistration, v), func(t *testing.T, c *Config) {
			assert.Equal(t, want, c.SchemaAutoRegistrationEnabled)
		}})
	}
	rows = append(rows, configAcceptRow{"schemaAutoRegistrationEnabled=empty", cfgMap(ConfigKeySchemaAutoRegistration, ""), func(t *testing.T, c *Config) {
		assert.False(t, c.SchemaAutoRegistrationEnabled)
	}})
	for _, d := range []string{"4", "6", "7", "2019-09", "2020-12"} {
		rows = append(rows, configAcceptRow{"jsonSchemaDefaultDraft=" + d, cfgMap(ConfigKeyJSONSchemaDefaultDraft, d), nil})
	}
	for _, u := range []struct{ label, val string }{
		{"http", "http://h"}, {"https-port", "https://h:8080"}, {"path-query", "http://h/p?q=1"},
	} {
		rows = append(rows,
			configAcceptRow{"endpoint=valid-" + u.label, cfgMap(ConfigKeyEndpoint, u.val), func(t *testing.T, c *Config) {
				require.NotNil(t, c.AWSConfig.BaseEndpoint)
				assert.Equal(t, u.val, *c.AWSConfig.BaseEndpoint)
			}},
			configAcceptRow{"proxyUrl=valid-" + u.label, cfgMap(ConfigKeyProxyURL, u.val), func(t *testing.T, c *Config) {
				assert.Equal(t, u.val, proxyOf(t, c).String())
			}})
	}
	return rows
}

// The compressionType alias was dropped, so the key has no effect. Java has
// no such key either, and only the key compression selects ZLIB.
func TestConfig_CompressionType_LegacyKeyIsIgnored(t *testing.T) {
	useTestRegion(t)
	cfg, err := LoadConfigFromMap(map[string]string{"compressionType": "ZLIB"})
	require.NoError(t, err)
	assert.Equal(t, "NONE", cfg.CompressionType)
}

// configRejectRow is one rejected input: a key, a value and the sentinel.
// text must occur in the error when it is not empty. noRegion runs the row
// with no region source.
type configRejectRow struct {
	name     string
	key, val string
	want     error
	text     string
	noRegion bool
}

// configRejectRows returns the rejected-value table. The key audit reads it.
func configRejectRows() []configRejectRow {
	rows := []configRejectRow{
		{name: "region=no-source", key: ConfigKeyRegion, want: ErrMissingRegion, noRegion: true},
		{name: "compression=empty", key: ConfigKeyCompressionType, val: "", want: ErrInvalidCompressionType, text: `""`},
		{name: "compression=GZip", key: ConfigKeyCompressionType, val: "GZip", want: ErrInvalidCompressionType, text: "GZip"},
		{name: "compression=snappy", key: ConfigKeyCompressionType, val: "snappy", want: ErrInvalidCompressionType, text: "snappy"},
		{name: "compatibility=empty", key: ConfigKeyCompatibility, val: "", want: ErrInvalidCompatibility, text: `""`},
		{name: "compatibility=FORWARDS", key: ConfigKeyCompatibility, val: "FORWARDS", want: ErrInvalidCompatibility, text: "FORWARDS"},
		{name: "compatibility=forwards", key: ConfigKeyCompatibility, val: "forwards", want: ErrInvalidCompatibility, text: "FORWARDS"},
		{name: "compatibility=NOT_A_MODE", key: ConfigKeyCompatibility, val: "NOT_A_MODE", want: ErrInvalidCompatibility, text: "NOT_A_MODE"},
		{name: "timeToLiveMillis=empty", key: ConfigKeyCacheTTLMillis, val: "", want: ErrInvalidCacheTTL, text: `""`},
		{name: "timeToLiveMillis=0", key: ConfigKeyCacheTTLMillis, val: "0", want: ErrInvalidCacheTTL, text: `"0"`},
		{name: "timeToLiveMillis=-1", key: ConfigKeyCacheTTLMillis, val: "-1", want: ErrInvalidCacheTTL, text: `"-1"`},
		{name: "timeToLiveMillis=not-a-number", key: ConfigKeyCacheTTLMillis, val: "not-a-number", want: ErrInvalidCacheTTL, text: "not-a-number"},
		{name: "cacheSize=empty", key: ConfigKeyCacheSize, val: "", want: ErrInvalidCacheSize, text: `""`},
		{name: "cacheSize=-1", key: ConfigKeyCacheSize, val: "-1", want: ErrInvalidCacheSize, text: `"-1"`},
		{name: "cacheSize=NaN", key: ConfigKeyCacheSize, val: "NaN", want: ErrInvalidCacheSize, text: "NaN"},
		{name: "avroRecordType=empty", key: ConfigKeyAvroRecordType, val: "", want: ErrInvalidAvroRecordType, text: `""`},
		{name: "avroRecordType=BOGUS", key: ConfigKeyAvroRecordType, val: "BOGUS", want: ErrInvalidAvroRecordType, text: "BOGUS"},
		{name: "avroRecordType=specific_record", key: ConfigKeyAvroRecordType, val: "specific_record", want: ErrInvalidAvroRecordType, text: "specific_record"},
		{name: "avroRecordType=GenericRecord", key: ConfigKeyAvroRecordType, val: "GenericRecord", want: ErrInvalidAvroRecordType, text: "GenericRecord"},
		{name: "avroRecordType=GENERIC", key: ConfigKeyAvroRecordType, val: "GENERIC", want: ErrInvalidAvroRecordType, text: "GENERIC"},
		{name: "protobufMessageType=empty", key: ConfigKeyProtobufMessageType, val: "", want: ErrInvalidProtobufMessageType, text: `""`},
		{name: "protobufMessageType=NOPE", key: ConfigKeyProtobufMessageType, val: "NOPE", want: ErrInvalidProtobufMessageType, text: "NOPE"},
		{name: "protobufMessageType=pojo", key: ConfigKeyProtobufMessageType, val: "pojo", want: ErrInvalidProtobufMessageType, text: "pojo"},
		{name: "protobufMessageType=dynamic_message", key: ConfigKeyProtobufMessageType, val: "dynamic_message", want: ErrInvalidProtobufMessageType, text: "dynamic_message"},
		{name: "protobufMessageType=PROTOBUF", key: ConfigKeyProtobufMessageType, val: "PROTOBUF", want: ErrInvalidProtobufMessageType, text: "PROTOBUF"},
		{name: "avroReaderSchema=not-json", key: ConfigKeyAvroReaderSchema, val: "not json", want: ErrInvalidAvroReaderSchema},
		{name: "avroReaderSchema=unknown-type", key: ConfigKeyAvroReaderSchema, val: `{"type":"nope"}`, want: ErrInvalidAvroReaderSchema},
		{name: "maxDecompressedBytes=0", key: ConfigKeyMaxDecompressedBytes, val: "0", want: ErrInvalidMaxDecompressedBytes, text: `"0"`},
		{name: "maxDecompressedBytes=-1", key: ConfigKeyMaxDecompressedBytes, val: "-1", want: ErrInvalidMaxDecompressedBytes, text: `"-1"`},
		{name: "maxDecompressedBytes=abc", key: ConfigKeyMaxDecompressedBytes, val: "abc", want: ErrInvalidMaxDecompressedBytes, text: "abc"},
	}
	rows = append(rows,
		configRejectRow{name: "maxDecompressedBytes=empty", key: ConfigKeyMaxDecompressedBytes, val: "", want: ErrInvalidMaxDecompressedBytes, text: `""`},
		configRejectRow{name: "maxDecompressedBytes=MaxInt", key: ConfigKeyMaxDecompressedBytes, val: strconv.Itoa(math.MaxInt), want: ErrInvalidMaxDecompressedBytes, text: strconv.Itoa(math.MaxInt)},
	)
	for _, d := range []string{"", "5", "07", "draft-07", "2020", "four"} {
		rows = append(rows, configRejectRow{name: "jsonSchemaDefaultDraft=" + d, key: ConfigKeyJSONSchemaDefaultDraft, val: d, want: ErrInvalidJSONSchemaDraft, text: d})
	}
	// Both URL keys take the same bad values. A good URL needs a scheme and a host.
	// Java takes a path such as "/path" when it reads the configuration. The
	// SDK then fails while it builds the Glue client. The endpoint override
	// wants a scheme, and the proxy configuration wants no path. No client
	// gets built either way, so "/path" is a bad value here too.
	bad := []struct{ label, val string }{
		{"text", "not a url"}, {"path-only", "/path"}, {"no-host", "http://"},
		{"no-scheme", "://bad"}, {"no-scheme-with-space", "://not a url"},
	}
	for _, b := range bad {
		for _, k := range []struct {
			key  string
			want error
		}{{ConfigKeyEndpoint, ErrInvalidEndpoint}, {ConfigKeyProxyURL, ErrInvalidProxyURL}} {
			rows = append(rows, configRejectRow{
				name: k.key + "=" + b.label, key: k.key, val: b.val, want: k.want, text: b.val,
			})
		}
	}
	return rows
}

// TestConfig_Accepts loads every accepted row with a fresh configuration.
func TestConfig_Accepts(t *testing.T) {
	for _, row := range configAcceptRows() {
		t.Run(row.name, func(t *testing.T) {
			useTestRegion(t)
			cfg, err := LoadConfigFromMap(row.in)
			require.NoError(t, err)
			require.NotNil(t, cfg)
			if row.check != nil {
				row.check(t, cfg)
			}
		})
	}
}

// TestConfig_Rejects loads every rejected row. Each error carries ErrGSR and
// the row's sentinel.
func TestConfig_Rejects(t *testing.T) {
	for _, row := range configRejectRows() {
		t.Run(row.name, func(t *testing.T) {
			if row.noRegion {
				hermeticAWSEnv(t)
				t.Setenv("AWS_REGION", "")
			} else {
				useTestRegion(t)
			}
			in := map[string]string{row.key: row.val}
			if row.noRegion {
				in = map[string]string{} // the key is absent, not empty
			}
			cfg, err := LoadConfigFromMap(in)
			require.Error(t, err)
			assert.Nil(t, cfg, "no configuration comes back with the error")
			assert.ErrorIs(t, err, row.want)
			assert.ErrorIs(t, err, ErrGSR)
			if row.text != "" {
				assert.Contains(t, err.Error(), row.text)
			}
		})
	}
}

// configKeyList is the hand list of every ConfigKey constant. validated says
// whether the code rejects some value of the key.
var configKeyList = []struct {
	name      string
	key       string
	validated bool
}{
	{"ConfigKeyRegion", ConfigKeyRegion, true},
	{"ConfigKeyEndpoint", ConfigKeyEndpoint, true},
	{"ConfigKeyProxyURL", ConfigKeyProxyURL, true},
	{"ConfigKeyRegistryName", ConfigKeyRegistryName, false},
	{"ConfigKeyCompatibility", ConfigKeyCompatibility, true},
	{"ConfigKeyDescription", ConfigKeyDescription, false},
	{"ConfigKeySchemaAutoRegistration", ConfigKeySchemaAutoRegistration, false},
	{"ConfigKeyCompressionType", ConfigKeyCompressionType, true},
	{"ConfigKeyCacheTTLMillis", ConfigKeyCacheTTLMillis, true},
	{"ConfigKeyCacheSize", ConfigKeyCacheSize, true},
	{"ConfigKeyAvroRecordType", ConfigKeyAvroRecordType, true},
	{"ConfigKeyProtobufMessageType", ConfigKeyProtobufMessageType, true},
	{"ConfigKeyTagsPrefix", ConfigKeyTagsPrefix, false},
	{"ConfigKeyMetadataPrefix", ConfigKeyMetadataPrefix, false},
	{"ConfigKeyUserAgentApp", ConfigKeyUserAgentApp, false},
	{"ConfigKeyAssumeRoleArn", ConfigKeyAssumeRoleArn, false},
	{"ConfigKeyAssumeRoleSessionName", ConfigKeyAssumeRoleSessionName, false},
	{"ConfigKeyAvroReaderSchema", ConfigKeyAvroReaderSchema, true},
	{"ConfigKeySchemaNameGenerationClass", ConfigKeySchemaNameGenerationClass, false},
	{"ConfigKeyJSONSchemaDefaultDraft", ConfigKeyJSONSchemaDefaultDraft, true},
	{"ConfigKeyMaxDecompressedBytes", ConfigKeyMaxDecompressedBytes, true},
}

// declaredConfigKeys parses config.go and returns the names of its ConfigKey
// constants, so that a new constant cannot escape the audit.
func declaredConfigKeys(t *testing.T) []string {
	t.Helper()
	file, err := parser.ParseFile(token.NewFileSet(), "config.go", nil, 0)
	require.NoError(t, err)
	var names []string
	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.CONST {
			continue
		}
		for _, spec := range gen.Specs {
			for _, id := range spec.(*ast.ValueSpec).Names {
				if strings.HasPrefix(id.Name, "ConfigKey") {
					names = append(names, id.Name)
				}
			}
		}
	}
	sort.Strings(names)
	return names
}

// auditConfigKeys returns one message for each key that lacks an accept row,
// or a reject row when the code validates the key. A prefix key is covered
// by any input key that starts with it.
func auditConfigKeys(accept []configAcceptRow, reject []configRejectRow) []string {
	var problems []string
	for _, k := range configKeyList {
		covered := false
		for _, row := range accept {
			for in := range row.in {
				covered = covered || in == k.key || (strings.HasSuffix(k.key, ".") && strings.HasPrefix(in, k.key))
			}
		}
		if !covered {
			problems = append(problems, k.name+": no accept row")
		}
		if !k.validated {
			continue
		}
		covered = false
		for _, row := range reject {
			covered = covered || row.key == k.key
		}
		if !covered {
			problems = append(problems, k.name+": no reject row")
		}
	}
	return problems
}

// TestConfig_KeyAudit reads the live rows. Every ConfigKey constant needs an
// accept row. A validated key needs a reject row too. The checks that follow
// prove that the audit fails when a row or a constant is missing.
func TestConfig_KeyAudit(t *testing.T) {
	accept, reject := configAcceptRows(), configRejectRows()

	t.Run("rows cover every key", func(t *testing.T) {
		assert.Empty(t, auditConfigKeys(accept, reject))
	})
	t.Run("hand list matches config.go", func(t *testing.T) {
		var listed []string
		for _, k := range configKeyList {
			listed = append(listed, k.name)
		}
		sort.Strings(listed)
		assert.Equal(t, declaredConfigKeys(t), listed, "add a row and a list entry for a new constant")
	})
	t.Run("a missing accept row is found", func(t *testing.T) {
		var kept []configAcceptRow
		for _, row := range accept {
			if _, has := row.in[ConfigKeyAvroReaderSchema]; !has {
				kept = append(kept, row)
			}
		}
		assert.Equal(t, []string{"ConfigKeyAvroReaderSchema: no accept row"}, auditConfigKeys(kept, reject))
	})
	t.Run("a missing reject row is found", func(t *testing.T) {
		var kept []configRejectRow
		for _, row := range reject {
			if row.key != ConfigKeyJSONSchemaDefaultDraft {
				kept = append(kept, row)
			}
		}
		assert.Equal(t, []string{"ConfigKeyJSONSchemaDefaultDraft: no reject row"}, auditConfigKeys(accept, kept))
	})
}

// TestConfig_RegionSources crosses the region key with both environment
// variables. A key that is present wins, even when it is empty: Java stores the
// empty text and asks no provider. An absent key falls to AWS_REGION, then
// AWS_DEFAULT_REGION. With none of them the load fails.
func TestConfig_RegionSources(t *testing.T) {
	keys := []struct{ label, val string }{{"unset", ""}, {"empty", ""}, {"us-west-2", "us-west-2"}}
	envs := []struct{ label, val string }{{"unset", ""}, {"set", "eu-west-1"}}
	defs := []struct{ label, val string }{{"unset", ""}, {"set", "ap-south-1"}}
	for _, k := range keys {
		for _, e := range envs {
			for _, d := range defs {
				t.Run("key="+k.label+"/AWS_REGION="+e.label+"/AWS_DEFAULT_REGION="+d.label, func(t *testing.T) {
					hermeticAWSEnv(t)
					t.Setenv("AWS_REGION", e.val)
					t.Setenv("AWS_DEFAULT_REGION", d.val)
					in := map[string]string{}
					if k.label != "unset" {
						in[ConfigKeyRegion] = k.val
					}
					want := k.val
					for _, next := range []string{e.val, d.val} {
						if want == "" && k.label == "unset" {
							want = next
						}
					}
					cfg, err := LoadConfigFromMap(in)
					if want == "" && k.label == "unset" {
						require.ErrorIs(t, err, ErrMissingRegion)
						assert.ErrorIs(t, err, ErrGSR)
						return
					}
					require.NoError(t, err, "an empty key is stored and fails at the Glue client")
					assert.Equal(t, want, cfg.Region)
					assert.Equal(t, want, cfg.AWSConfig.Region)
				})
			}
		}
	}
}

// TestConfig_DescriptionSources crosses the region source, the registry name
// and the description. An absent description becomes
// DEFAULT-DESCRIPTION-<region>-<registry>. Any other text passes through, and
// so does the empty text, as Java sends it.
func TestConfig_DescriptionSources(t *testing.T) {
	for _, region := range []string{"key", "env"} {
		for _, reg := range []string{"unset", "my-registry"} {
			for _, desc := range []string{"absent", "empty", "user supplied"} {
				t.Run("region="+region+"/registry.name="+reg+"/description="+desc, func(t *testing.T) {
					hermeticAWSEnv(t)
					in := map[string]string{}
					wantRegion := "us-east-2"
					if region == "key" {
						in[ConfigKeyRegion] = wantRegion
						t.Setenv("AWS_REGION", "us-west-1")
					} else {
						wantRegion = "ap-south-1"
						t.Setenv("AWS_REGION", wantRegion)
					}
					wantRegistry := "default-registry"
					if reg != "unset" {
						in[ConfigKeyRegistryName], wantRegistry = reg, reg
					}
					want := "DEFAULT-DESCRIPTION-" + wantRegion + "-" + wantRegistry
					switch desc {
					case "empty":
						in[ConfigKeyDescription], want = "", ""
					case "user supplied":
						in[ConfigKeyDescription], want = desc, desc
					}
					cfg, err := LoadConfigFromMap(in)
					require.NoError(t, err)
					assert.Equal(t, wantRegistry, cfg.RegistryName)
					assert.Equal(t, want, cfg.Description)
				})
			}
		}
	}
}

// userAgentHeader runs the installed API options on a synthetic stack and
// returns the User-Agent header that the stack builds.
func userAgentHeader(t *testing.T, cfg *Config) string {
	t.Helper()
	require.NotEmpty(t, cfg.AWSConfig.APIOptions, "user-agent middleware must be installed")
	stack := smithymiddleware.NewStack("ua-test", smithyhttp.NewStackRequest)
	for _, opt := range cfg.AWSConfig.APIOptions {
		require.NoError(t, opt(stack))
	}
	require.NoError(t, awsmiddleware.AddRequestUserAgentMiddleware(stack))
	var captured http.Header
	require.NoError(t, stack.Build.Add(
		smithymiddleware.BuildMiddlewareFunc("ua-inspector",
			func(ctx context.Context, in smithymiddleware.BuildInput, next smithymiddleware.BuildHandler) (smithymiddleware.BuildOutput, smithymiddleware.Metadata, error) {
				captured = in.Request.(*smithyhttp.Request).Header.Clone()
				return next.HandleBuild(ctx, in)
			}),
		smithymiddleware.After,
	))
	handler := smithymiddleware.DecorateHandler(
		smithymiddleware.HandlerFunc(func(context.Context, interface{}) (interface{}, smithymiddleware.Metadata, error) {
			return nil, smithymiddleware.Metadata{}, nil
		}), stack)
	_, _, err := handler.Handle(context.Background(), nil)
	require.NoError(t, err)
	ua := captured.Get("User-Agent")
	require.NotEmpty(t, ua, "User-Agent header must be populated by the middleware")
	return ua
}

// TestConfig_UserAgentApp covers the three forms of the userAgentApp key. The
// raw value stays in Config. The resolved value reaches the header.
func TestConfig_UserAgentApp(t *testing.T) {
	for _, tc := range []struct {
		name, raw, effective string
		set                  bool
	}{
		{"absent", "", "default", false},
		{"empty", "", "default", true},
		{"my-service", "my-service", "my-service", true},
	} {
		t.Run("userAgentApp="+tc.name, func(t *testing.T) {
			useTestRegion(t)
			in := map[string]string{}
			if tc.set {
				in[ConfigKeyUserAgentApp] = tc.raw
			}
			cfg, err := LoadConfigFromMap(in)
			require.NoError(t, err)
			assert.Equal(t, tc.raw, cfg.UserAgentApp, "the raw value is kept")
			assert.Equal(t, tc.effective, cfg.EffectiveUserAgentApp)
			assert.Contains(t, userAgentHeader(t, cfg), "glue-schema-registry-go/"+tc.effective)
		})
	}
}

func TestConfig_ProxyURL_PopulatesHTTPClient(t *testing.T) {
	useTestRegion(t)
	const proxyURL = "http://proxy.local:8888"
	cfg, err := LoadConfigFromMap(map[string]string{ConfigKeyProxyURL: proxyURL})
	require.NoError(t, err)
	assert.Equal(t, proxyURL, cfg.ProxyURL)

	// Walk the client down to its transport and call Proxy to prove the
	// configured URL flows through.
	client, ok := cfg.AWSConfig.HTTPClient.(*awshttp.BuildableClient)
	require.True(t, ok, "expected aws.Config.HTTPClient to be *awshttp.BuildableClient, got %T", cfg.AWSConfig.HTTPClient)
	transport := client.GetTransport()
	require.NotNil(t, transport.Proxy, "expected transport.Proxy to be non-nil when proxyUrl is configured")

	// http.ProxyURL ignores the request URL and returns the configured URL
	// for every request, so any non-nil *url.URL on the probe is fine.
	probeURL, err := url.Parse("https://glue.us-east-1.amazonaws.com/")
	require.NoError(t, err)
	got, err := transport.Proxy(&http.Request{URL: probeURL})
	require.NoError(t, err)
	require.NotNil(t, got, "transport.Proxy returned nil URL for configured proxyUrl")
	assert.Equal(t, proxyURL, got.String())
}

// TestConfig_ProxyURL_AbsentNoProxyInstalled covers the negative path of
// the proxy wiring. When `proxyUrl` is absent, LoadConfigFromMap does not
// install a custom HTTPClient. cfg.AWSConfig.HTTPClient stays nil.
// The SDK then falls back to its own default chain.
func TestConfig_ProxyURL_AbsentNoProxyInstalled(t *testing.T) {
	useTestRegion(t)
	cfg, err := LoadConfigFromMap(map[string]string{})
	require.NoError(t, err)
	assert.Empty(t, cfg.ProxyURL)
	assert.Nil(t, cfg.AWSConfig.HTTPClient, "expected no HTTPClient installed when proxyUrl is absent")
}

// Sanity check that the constants exposed by core/config.go are the
// string values Java emits, not Go-idiomatic snake_case. Java callers
// targeting the same config keys must get the same behavior.
func TestConfigKeys_AreJavaIdentical(t *testing.T) {
	useTestRegion(t)
	pairs := map[string]string{
		"region":                        ConfigKeyRegion,
		"endpoint":                      ConfigKeyEndpoint,
		"proxyUrl":                      ConfigKeyProxyURL,
		"registry.name":                 ConfigKeyRegistryName,
		"compatibility":                 ConfigKeyCompatibility,
		"description":                   ConfigKeyDescription,
		"schemaAutoRegistrationEnabled": ConfigKeySchemaAutoRegistration,
		"compression":                   ConfigKeyCompressionType,
		"timeToLiveMillis":              ConfigKeyCacheTTLMillis,
		"cacheSize":                     ConfigKeyCacheSize,
		"avroRecordType":                ConfigKeyAvroRecordType,
		"protobufMessageType":           ConfigKeyProtobufMessageType,
		"userAgentApp":                  ConfigKeyUserAgentApp,
		"assumeRoleArn":                 ConfigKeyAssumeRoleArn,
		"assumeRoleSessionName":         ConfigKeyAssumeRoleSessionName,
		"schemaNameGenerationClass":     ConfigKeySchemaNameGenerationClass,
		"avroReaderSchema":              ConfigKeyAvroReaderSchema,
		"jsonSchemaDefaultDraft":        ConfigKeyJSONSchemaDefaultDraft,
		"maxDecompressedBytes":          ConfigKeyMaxDecompressedBytes,
	}
	for want, got := range pairs {
		assert.Equal(t, want, got, "config-key constant must match the Java constant string")
	}
}

// TestEncoder_Construction_PopulatesMetadataField verifies that NewGsrEncoder
// threads Config.Metadata into the GsrEncoder.metadata field at construction
// time. It is not a round-trip encode test. It exercises the
// construction path only. metadata_test.go covers the encode-time flush.
func TestEncoder_Construction_PopulatesMetadataField(t *testing.T) {
	useTestRegion(t)
	enc, err := NewGsrEncoder(map[string]string{
		"metadata.commit":  "abc123",
		"metadata.version": "1.0.0",
	})
	require.NoError(t, err)
	require.NotNil(t, enc)
	defer enc.Close()

	// GsrEncoder.metadata is a package-private field; this test is in the
	// same package (package gsrserde) so direct access is valid.
	assert.Equal(t, map[string]string{
		"commit":  "abc123",
		"version": "1.0.0",
	}, enc.metadata, "GsrEncoder.metadata must equal Config.Metadata from the constructor")
}
