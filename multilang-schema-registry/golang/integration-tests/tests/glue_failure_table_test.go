//go:build integration

package integration_tests

// Glue failure tables for the encoder and the decoder, run against the fake.
// Every row builds its own fake, encoder and decoder, so no row reads state
// that another row wrote. The write counts are literals, not computed.

import (
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	smithy "github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/wire"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
)

// glueFailure is one Glue error. The target builds a fresh pointer for
// require.ErrorAs, and code is the API error code that Glue sends.
type glueFailure struct {
	err    error
	target func() any
	code   string
}

func notFoundFailure(msg string) glueFailure {
	return glueFailure{
		err:    &types.EntityNotFoundException{Message: ptr(msg)},
		target: func() any { return new(*types.EntityNotFoundException) },
		code:   "EntityNotFoundException",
	}
}

var (
	failAccessDenied = glueFailure{
		err:    &types.AccessDeniedException{Message: ptr("denied")},
		target: func() any { return new(*types.AccessDeniedException) },
		code:   "AccessDeniedException",
	}
	failThrottling = glueFailure{
		err:    throttlingError{},
		target: func() any { return new(throttlingError) },
		code:   "ThrottlingException",
	}
	failInvalidInput = glueFailure{
		err:    &types.InvalidInputException{Message: ptr("Schema version is incompatible with the existing schema")},
		target: func() any { return new(*types.InvalidInputException) },
		code:   "InvalidInputException",
	}
	failSchemaMissing  = notFoundFailure("Schema is not found.")
	failVersionMissing = notFoundFailure("Schema version is not found.")
	failOtherNotFound  = notFoundFailure("Registry is not found.")
	failAlreadyExists  = glueFailure{
		err:    &types.AlreadyExistsException{Message: ptr("exists")},
		target: func() any { return new(*types.AlreadyExistsException) },
		code:   "AlreadyExistsException",
	}
)

// requireFailure checks that err carries the failure: its Go type, the API
// error code, and the message that Glue sent.
func requireFailure(t *testing.T, err error, f glueFailure) {
	t.Helper()
	require.ErrorAs(t, err, f.target(), "typed Glue error must survive")
	var api, sent smithy.APIError
	require.ErrorAs(t, err, &api, "smithy API error must survive")
	require.True(t, errors.As(f.err, &sent))
	require.Equal(t, f.code, api.ErrorCode())
	require.Equal(t, sent.ErrorMessage(), api.ErrorMessage())
}

// The call that fails. Lookup forces GetSchemaByDefinition to fail. Create
// starts from a registry without the schema and fails CreateSchema. Register
// starts from a registry that holds another version of the schema and fails
// RegisterSchemaVersion.
type failingCall string

const (
	atLookup   failingCall = "lookup"
	atCreate   failingCall = "create"
	atRegister failingCall = "register"
)

// What Encode returns: a frame, the typed Glue error, or the
// auto-registration sentinel.
type encodeOutcome string

const (
	encodes  encodeOutcome = "ok"
	typed    encodeOutcome = "typed"
	disabled encodeOutcome = "disabled"
)

// callCounts are the writes the row expects after one Encode. Every row also
// expects exactly one GetSchemaByDefinition call and no other call.
type callCounts struct{ create, register, put int }

// TestGlueFailures_Encoder crosses the failing call, the failure kind and
// the auto-registration flag: 30 rows.
func TestGlueFailures_Encoder(t *testing.T) {
	t.Parallel()
	scenarioGate(t, false, true)
	const (
		name    = "c2-schema"
		def     = negativeAvroSchema
		otherID = "00000000-0000-0000-0000-0000000000aa"
	)
	tests := []struct {
		name   string
		at     failingCall
		fail   glueFailure
		auto   bool
		want   encodeOutcome
		counts callCounts
	}{
		// A lookup error that is not a recognised not-found never reaches a
		// write, with auto-registration on or off.
		{"lookup/AccessDenied/auto", atLookup, failAccessDenied, true, typed, callCounts{0, 0, 0}},
		{"lookup/AccessDenied/manual", atLookup, failAccessDenied, false, typed, callCounts{0, 0, 0}},
		{"lookup/Throttling/auto", atLookup, failThrottling, true, typed, callCounts{0, 0, 0}},
		{"lookup/Throttling/manual", atLookup, failThrottling, false, typed, callCounts{0, 0, 0}},
		{"lookup/InvalidInput/auto", atLookup, failInvalidInput, true, typed, callCounts{0, 0, 0}},
		{"lookup/InvalidInput/manual", atLookup, failInvalidInput, false, typed, callCounts{0, 0, 0}},
		{"lookup/OtherNotFound/auto", atLookup, failOtherNotFound, true, typed, callCounts{0, 0, 0}},
		{"lookup/OtherNotFound/manual", atLookup, failOtherNotFound, false, typed, callCounts{0, 0, 0}},
		{"lookup/AlreadyExists/auto", atLookup, failAlreadyExists, true, typed, callCounts{0, 0, 0}},
		{"lookup/AlreadyExists/manual", atLookup, failAlreadyExists, false, typed, callCounts{0, 0, 0}},
		// The two recognised not-found messages pick the write.
		{"lookup/SchemaMissing/auto", atLookup, failSchemaMissing, true, encodes, callCounts{1, 0, 1}},
		{"lookup/SchemaMissing/manual", atLookup, failSchemaMissing, false, disabled, callCounts{0, 0, 0}},
		{"lookup/VersionMissing/auto", atLookup, failVersionMissing, true, encodes, callCounts{0, 1, 1}},
		{"lookup/VersionMissing/manual", atLookup, failVersionMissing, false, disabled, callCounts{0, 0, 0}},
		// CreateSchema fails after the lookup found no schema.
		{"create/AccessDenied/auto", atCreate, failAccessDenied, true, typed, callCounts{1, 0, 0}},
		{"create/Throttling/auto", atCreate, failThrottling, true, typed, callCounts{1, 0, 0}},
		{"create/InvalidInput/auto", atCreate, failInvalidInput, true, typed, callCounts{1, 0, 0}},
		{"create/SchemaMissing/auto", atCreate, failSchemaMissing, true, typed, callCounts{1, 0, 0}},
		{"create/VersionMissing/auto", atCreate, failVersionMissing, true, typed, callCounts{1, 0, 0}},
		{"create/OtherNotFound/auto", atCreate, failOtherNotFound, true, typed, callCounts{1, 0, 0}},
		{"create/AlreadyExists/auto", atCreate, failAlreadyExists, true, encodes, callCounts{1, 1, 1}},
		{"create/manual", atCreate, failAccessDenied, false, disabled, callCounts{0, 0, 0}},
		// RegisterSchemaVersion fails after the lookup found no such version.
		{"register/AccessDenied/auto", atRegister, failAccessDenied, true, typed, callCounts{0, 1, 0}},
		{"register/Throttling/auto", atRegister, failThrottling, true, typed, callCounts{0, 1, 0}},
		{"register/InvalidInput/auto", atRegister, failInvalidInput, true, typed, callCounts{0, 1, 0}},
		{"register/SchemaMissing/auto", atRegister, failSchemaMissing, true, typed, callCounts{0, 1, 0}},
		{"register/VersionMissing/auto", atRegister, failVersionMissing, true, typed, callCounts{0, 1, 0}},
		{"register/OtherNotFound/auto", atRegister, failOtherNotFound, true, typed, callCounts{0, 1, 0}},
		{"register/AlreadyExists/auto", atRegister, failAlreadyExists, true, typed, callCounts{0, 1, 0}},
		{"register/manual", atRegister, failAccessDenied, false, disabled, callCounts{0, 0, 0}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := newGlueHandle(t)
			// Below the lookup, only the failing call is forced. The lookup
			// answers from the fake's state: empty, or one other version.
			switch tc.at {
			case atLookup:
				h.Fake.ForceGetSchemaError = tc.fail.err
			case atCreate:
				h.Fake.ForceCreateError = tc.fail.err
			case atRegister:
				h.Fake.Seed(testRegistryName, name, `{"type":"string"}`, types.DataFormatAvro, otherID)
				h.Fake.ForceRegisterError = tc.fail.err
			}
			enc := newEncoder(t, h, func(o *gsrcore.GsrEncoderOptions) {
				o.Compatibility = "BACKWARD"
				o.SchemaAutoRegistrationEnabled = tc.auto
			})

			frame, err := enc.Encode([]byte("payload"), name, schemaOf(name, def, "AVRO"))

			switch tc.want {
			case encodes:
				require.NoError(t, err)
				f := assertFrame(t, frame, wire.CompressionNone)
				stored, ok := h.Fake.VersionIDFor(testRegistryName, name, def)
				require.True(t, ok, "the fake stored no version for the definition")
				require.Equal(t, stored, f.VersionID)
			case typed:
				require.Error(t, err)
				requireFailure(t, err, tc.fail)
				require.NotErrorIs(t, err, gsrcore.ErrSchemaAutoRegistrationDisabled)
			case disabled:
				require.Error(t, err)
				require.ErrorIs(t, err, gsrcore.ErrSchemaAutoRegistrationDisabled)
			}
			require.Equal(t, 1, h.Fake.Count("GetSchemaByDefinition"), "lookup calls")
			require.Equal(t, tc.counts.create, h.Fake.Count("CreateSchema"), "CreateSchema calls")
			require.Equal(t, tc.counts.register, h.Fake.Count("RegisterSchemaVersion"), "RegisterSchemaVersion calls")
			require.Equal(t, tc.counts.put, h.Fake.Count("PutSchemaVersionMetadata"), "PutSchemaVersionMetadata calls")
			require.Len(t, h.Fake.Calls(), 1+tc.counts.create+tc.counts.register+tc.counts.put, "no other Glue call")
		})
	}
}

// TestGlueFailures_Decoder covers GetSchemaVersion failures: 6 rows. A cold decoder
// surfaces the Glue error after one GetSchemaVersion call. A primed decoder
// never asks Glue.
func TestGlueFailures_Decoder(t *testing.T) {
	t.Parallel()
	scenarioGate(t, false, true)
	const versionID = "00112233-4455-6677-8899-aabbccddeeff"
	tests := []struct {
		name   string
		fail   glueFailure
		primed bool
	}{
		{"AccessDenied/cold", failAccessDenied, false},
		{"Throttling/cold", failThrottling, false},
		{"VersionMissing/cold", failVersionMissing, false},
		{"AccessDenied/primed", failAccessDenied, true},
		{"Throttling/primed", failThrottling, true},
		{"VersionMissing/primed", failVersionMissing, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := newGlueHandle(t)
			h.Fake.ForceGetVersionError = tc.fail.err
			dec := newDecoder(t, h)
			if tc.primed {
				gsrcore.PrimeSchemaCache(dec, versionID, schemaOf("c2-decode", negativeAvroSchema, "AVRO"))
			}
			frame := wire.Build(t, versionID, wire.CompressionNone, []byte("payload"))

			body, err := dec.Decode(frame)

			if tc.primed {
				require.NoError(t, err)
				require.Equal(t, []byte("payload"), body)
				require.Equal(t, 0, h.Fake.Count("GetSchemaVersion"), "a primed decoder must not ask Glue")
				return
			}
			require.Error(t, err)
			requireFailure(t, err, tc.fail)
			require.Nil(t, body)
			require.Equal(t, 1, h.Fake.Count("GetSchemaVersion"), "GetSchemaVersion calls")
		})
	}
}
