package deserializer

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/gluefake"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/common"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/deserializer/avro"
)

// primedJSONDecoder returns a decoder whose cache holds the JSON schema. The
// fake Glue client serves the same schema, because Close empties the cache
// and later lookups fall through to the client.
func primedJSONDecoder(t *testing.T) *gsrcore.GsrDecoder {
	t.Helper()
	fake := &fakeGlueClient{}
	definition := jsonSchemaDefinition
	fake.On("GetSchemaVersion", mock.Anything, mock.Anything).Return(&glue.GetSchemaVersionOutput{
		SchemaDefinition: &definition,
		DataFormat:       types.DataFormatJson,
	}, nil).Maybe()
	return newCoreDecoder(t, fake, map[string]*gsrcore.Schema{
		knownJSONVersionID: {
			SchemaName:       "topic",
			SchemaDefinition: jsonSchemaDefinition,
			DataFormat:       "JSON",
			SchemaVersionID:  knownJSONVersionID,
		},
	})
}

// servingJSONDeserializer returns a deserializer over a primed decoder whose
// Glue fake would serve the JSON schema. A Glue call would succeed, so a zero
// call count shows that no call was made.
func servingJSONDeserializer(t *testing.T) (*Deserializer, *gsrcore.GsrDecoder, *gluefake.Scripted) {
	t.Helper()
	fake := &gluefake.Scripted{OnGetSchemaVersion: gluefake.ServesSchema(types.DataFormatJson, jsonSchemaDefinition)}
	dec := newCoreDecoder(t, fake, map[string]*gsrcore.Schema{
		knownJSONVersionID: {SchemaName: "topic", SchemaDefinition: jsonSchemaDefinition, DataFormat: "JSON", SchemaVersionID: knownJSONVersionID},
	})
	d, err := NewDeserializerWithDecoder(jsonConfig(), dec)
	require.NoError(t, err)
	return d, dec, fake
}

// TestDeserializer_StateTable calls each entry point in three states: open,
// closed, and with only the core decoder closed. A closed deserializer
// returns ErrClosed before it looks at the input, so nil input gives
// ErrClosed too. CanDeserialize reads only the header and answers the same in
// every state. No row calls Glue.
func TestDeserializer_StateTable(t *testing.T) {
	inputs := map[string]func(*testing.T) []byte{
		"frame":        func(t *testing.T) []byte { return framePayload(t, knownJSONVersionID, []byte(`{"name":"bob"}`)) },
		"short-header": func(*testing.T) []byte { return []byte{0x03, 0x00, 0x01} },
		"non-GSR":      func(*testing.T) []byte { return []byte("not GSR") },
		"nil":          func(*testing.T) []byte { return nil },
	}
	rows := []struct {
		op, state, input string
		// want is a bool for CanDeserialize. It is a format name or an error
		// for the other calls.
		want any
	}{
		{"CanDeserialize", "open", "frame", true},
		{"CanDeserialize", "open", "non-GSR", false},
		{"CanDeserialize", "open", "nil", false},
		{"GetSchema", "open", "frame", "JSON"},
		{"GetSchema", "open", "nil", ErrNilData},
		{"Deserialize", "closed", "frame", ErrClosed},
		{"Deserialize", "closed", "short-header", ErrClosed},
		{"Deserialize", "closed", "nil", ErrClosed},
		{"GetSchema", "closed", "frame", ErrClosed},
		{"GetSchema", "closed", "nil", ErrClosed},
		{"CanDeserialize", "closed", "frame", true},
		{"CanDeserialize", "closed", "nil", false},
		{"Deserialize", "core-closed", "frame", ErrClosed},
		{"GetSchema", "core-closed", "frame", ErrClosed},
		{"CanDeserialize", "core-closed", "frame", true},
		{"Close", "closed", "-", nil},
		{"Close", "nil-receiver", "-", nil},
	}
	for _, row := range rows {
		t.Run(row.op+"/"+row.state+"/"+row.input, func(t *testing.T) {
			d, dec, fake := servingJSONDeserializer(t)
			switch row.state {
			case "closed":
				require.NoError(t, d.Close())
			case "core-closed":
				require.NoError(t, dec.Close())
			case "nil-receiver":
				d = nil
			}
			var data []byte
			if in := inputs[row.input]; in != nil {
				data = in(t)
			}

			switch row.op {
			case "CanDeserialize":
				require.Equal(t, row.want, d.CanDeserialize(data))
			case "GetSchema":
				schema, err := d.GetSchema(data)
				if format, ok := row.want.(string); ok {
					require.NoError(t, err)
					require.Equal(t, format, schema.DataFormat)
					break
				}
				require.ErrorIs(t, err, row.want.(error))
				require.Nil(t, schema)
			case "Deserialize":
				got, err := d.Deserialize("topic", data)
				require.ErrorIs(t, err, row.want.(error))
				require.Nil(t, got)
			case "Close":
				require.NoError(t, d.Close(), "Close is a no-op")
			}
			require.Zero(t, fake.Count("GetSchemaVersion"), "GetSchemaVersion calls")
		})
	}
}

// TestDeserializer_CloseRace closes the deserializer while calls run. Each
// call either succeeds or reports ErrClosed, and the race detector sees no
// data race. Afterwards every call reports ErrClosed and a second Close is a
// no-op.
func TestDeserializer_CloseRace(t *testing.T) {
	rows := []struct {
		name                string
		workers, iterations int
		closeAfter          time.Duration
		frame               func(t *testing.T) []byte
	}{
		// Eight workers decode a cached frame while Close lands.
		{"cached-frame/workers=8/iterations=50/close-after=0", 8, 50, 0, func(t *testing.T) []byte {
			return framePayload(t, knownJSONVersionID, []byte(`{"name":"bob"}`))
		}},
		// Close lands while a 48 MiB frame is still inflating. The JSON string
		// stays valid whichever way the race goes.
		{"zlib-48MiB/workers=1/iterations=1/close-after=5ms", 1, 1, 5 * time.Millisecond, func(t *testing.T) []byte {
			return zlibFrame(t, knownJSONVersionID, append(append([]byte(`"`), bytes.Repeat([]byte("a"), 48<<20)...), '"'))
		}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			d, err := NewDeserializerWithDecoder(jsonConfig(), primedJSONDecoder(t))
			require.NoError(t, err)
			data := row.frame(t)

			var closeErr error
			res := testkit.RunCloseRace(t, testkit.CloseRace{
				Workers: row.workers, Iterations: row.iterations, CloseAfter: row.closeAfter,
				Op: func() error {
					_, err := d.Deserialize("topic", data)
					if err != nil {
						assert.ErrorIs(t, err, ErrClosed, "a call during the race")
					}
					return err
				},
				Close:    func() error { closeErr = d.Close(); return nil },
				IsClosed: func(err error) bool { return errors.Is(err, ErrClosed) },
			})
			require.NoError(t, closeErr, "Close during the race")
			require.Equal(t, row.workers*row.iterations, res.OK+res.Closed, "every call succeeds or reports ErrClosed")

			got, err := d.Deserialize("topic", data)
			require.ErrorIs(t, err, ErrClosed, "a call after the race")
			require.Nil(t, got)
			require.NoError(t, d.Close(), "a second Close is a no-op")
		})
	}
}

// TestDeserializer_Constructors checks both constructors. A configured format
// is built at construction, so its bad settings fail there. Without a
// configured Avro format, a malformed reader schema fails on the first Avro
// frame instead. It is a caller configuration error, so it stays outside
// ErrGSR.
func TestDeserializer_Constructors(t *testing.T) {
	invalid := func() *common.Configuration {
		return common.NewConfiguration(map[string]any{
			common.DataFormatTypeKey:   common.DataFormatJSON,
			common.AvroRecordTypeKey:   42,
			common.GSRConfigPathKey:    "not a map",
			common.AvroReaderSchemaKey: 7,
		})
	}
	format := func(f common.DataFormat, extra map[string]any) func() *common.Configuration {
		return func() *common.Configuration { return testkit.Config(f, extra) }
	}
	malformedReader := map[string]any{common.AvroReaderSchemaKey: "{not avro"}
	// build names the constructor: production, production+glue-option,
	// with-decoder or nil-decoder. A nil cfg passes a nil configuration.
	// invalid says that Validate rejects the configuration. The error must
	// hold wantText; an empty wantText means success. avroErr is the error of
	// the first Avro frame after a successful build. The two config=invalid
	// rows of the decoder constructor show that the error names every bad key.
	rows := []struct {
		name     string
		cfg      func() *common.Configuration
		build    string
		invalid  bool
		wantText string
		wantIs   error
		avroErr  error
	}{
		{name: "production/config=nil", build: "production", wantText: "configuration cannot be nil"},
		{name: "production/config=invalid/option=none", cfg: invalid, build: "production", invalid: true, wantText: common.AvroReaderSchemaKey},
		{name: "production/config=invalid/option=glue-client", cfg: invalid, build: "production+glue-option", invalid: true, wantText: common.AvroReaderSchemaKey},
		{name: "with-decoder/config=nil", build: "with-decoder", wantText: "configuration cannot be nil"},
		{name: "with-decoder/decoder=nil", cfg: jsonConfig, build: "nil-decoder", wantText: "decoder cannot be nil"},
		{name: "with-decoder/config=invalid/key=" + common.AvroRecordTypeKey, cfg: invalid, build: "with-decoder", invalid: true, wantText: common.AvroRecordTypeKey},
		{name: "with-decoder/config=invalid/key=" + common.GSRConfigPathKey, cfg: invalid, build: "with-decoder", invalid: true, wantText: common.GSRConfigPathKey},
		{name: "with-decoder/format=99/reader=absent", cfg: format(common.DataFormat(99), nil), build: "with-decoder", wantText: common.DataFormatTypeKey},
		{name: "with-decoder/format=unset/reader=absent", cfg: func() *common.Configuration { return common.NewConfiguration(nil) }, build: "with-decoder"},
		{name: "with-decoder/format=AVRO/reader=absent", cfg: format(common.DataFormatAvro, nil), build: "with-decoder"},
		{name: "with-decoder/format=JSON/reader=absent", cfg: jsonConfig, build: "with-decoder"},
		{name: "with-decoder/format=PROTOBUF/reader=absent", cfg: format(common.DataFormatProtobuf, nil), build: "with-decoder"},
		{name: "with-decoder/format=AVRO/reader=malformed", cfg: format(common.DataFormatAvro, malformedReader), build: "with-decoder", wantText: "invalid reader schema", wantIs: avro.ErrInvalidAvroReaderSchema},
		{name: "with-decoder/format=JSON/reader=malformed", cfg: format(common.DataFormatJSON, malformedReader), build: "with-decoder", avroErr: avro.ErrInvalidAvroReaderSchema},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			var cfg *common.Configuration
			if row.cfg != nil {
				cfg = row.cfg()
			}
			if row.invalid {
				require.Error(t, cfg.Validate())
			}
			fake := &gluefake.Scripted{}
			var d *Deserializer
			var err error
			switch row.build {
			case "production":
				d, err = NewDeserializer(cfg)
			case "production+glue-option":
				d, err = NewDeserializer(cfg, gsrcore.WithGlueClient(fake))
			case "with-decoder":
				d, err = NewDeserializerWithDecoder(cfg, primedAvroDecoder(t))
			case "nil-decoder":
				d, err = NewDeserializerWithDecoder(cfg, nil)
			}
			require.Zero(t, fake.Count("GetSchemaVersion"), "the constructor calls no Glue method")
			if row.wantText != "" {
				require.Error(t, err)
				require.ErrorContains(t, err, row.wantText)
				if row.wantIs != nil {
					require.ErrorIs(t, err, row.wantIs)
				}
				require.Nil(t, d, "a failed constructor returns no half-built deserializer")
				return
			}
			require.NoError(t, err)
			require.Equal(t, cfg, d.GetConfiguration(), "the deserializer keeps the configuration")
			if row.avroErr != nil {
				_, err := d.Deserialize("topic", avroUserFrame(t))
				require.ErrorIs(t, err, row.avroErr)
				require.NotErrorIs(t, err, gsrcore.ErrGSR, "a caller configuration error stays outside ErrGSR")
			}
			require.NoError(t, d.Close())
		})
	}
}
