package gsrserde

import (
	"errors"
	"fmt"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	smithy "github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/gluefake"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/wire"
)

type (
	lookupFn   = func(*glue.GetSchemaByDefinitionInput) (*glue.GetSchemaByDefinitionOutput, error)
	createFn   = func(*glue.CreateSchemaInput) (*glue.CreateSchemaOutput, error)
	registerFn = func(*glue.RegisterSchemaVersionInput) (*glue.RegisterSchemaVersionOutput, error)
)

func lookupReturns(out *glue.GetSchemaByDefinitionOutput, err error) lookupFn {
	return func(*glue.GetSchemaByDefinitionInput) (*glue.GetSchemaByDefinitionOutput, error) { return out, err }
}
func createReturns(out *glue.CreateSchemaOutput, err error) createFn {
	return func(*glue.CreateSchemaInput) (*glue.CreateSchemaOutput, error) { return out, err }
}
func registerReturns(out *glue.RegisterSchemaVersionOutput, err error) registerFn {
	return func(*glue.RegisterSchemaVersionInput) (*glue.RegisterSchemaVersionOutput, error) { return out, err }
}
func lookupStatus(status types.SchemaVersionStatus) lookupFn {
	return lookupReturns(&glue.GetSchemaByDefinitionOutput{SchemaVersionId: aws.String(uuidN(1)), Status: status}, nil)
}

// dispatchWant is the oracle of one row. An empty id wants an error.
// The cause is must pass errors.Is, and as is a fresh errors.As target.
// The field code is the smithy error code. With fetchGSR set, ErrGSR is in
// the chain below Encode.
type dispatchWant struct {
	id                 string
	creates, registers int
	is                 error
	as                 any
	code, text         string
	fetchGSR           bool
}

type dispatchRow struct {
	name     string
	auto     bool
	lookup   lookupFn
	create   createFn
	register registerFn
	want     dispatchWant
}

const dispatchDef = `{"type":"object"}`

// lookupRows crosses the 13 lookup outcomes with auto-registration. Only the
// two recognised not-found messages with auto-registration on write.
func lookupRows() []dispatchRow {
	throttled, denied := newThrottlingError(), newAccessDeniedError()
	invalid := &types.InvalidInputException{Message: aws.String("Schema definition is invalid")}
	plain := errors.New("schema not found")
	nilMessage := &types.EntityNotFoundException{}
	registryMissing := notFoundWith("Registry is not found.")
	schemaMissing, versionMissing := notFoundWith(schemaNotFoundMsg), notFoundWith(schemaVersionNotFoundMsg)

	type outcome struct {
		name   string
		lookup lookupFn
		want   func(auto bool) dispatchWant
	}
	same := func(w dispatchWant) func(bool) dispatchWant { return func(bool) dispatchWant { return w } }
	status := func(s types.SchemaVersionStatus) outcome {
		return outcome{"status=" + string(s), lookupStatus(s),
			same(dispatchWant{text: "Schema Found but status is " + string(s), fetchGSR: true})}
	}
	notFound := func(name string, err error, creates, registers int) outcome {
		return outcome{name, lookupReturns(nil, err), func(auto bool) dispatchWant {
			if !auto {
				// The not-found error stays in the chain, as in Java.
				return dispatchWant{is: ErrSchemaAutoRegistrationDisabled, as: new(*types.EntityNotFoundException),
					text: `schema "orders" not registered`, fetchGSR: true}
			}
			return dispatchWant{id: uuidN(3), creates: creates, registers: registers}
		}}
	}
	outcomes := []outcome{
		{"status=AVAILABLE", lookupStatus(types.SchemaVersionStatusAvailable), same(dispatchWant{id: uuidN(1)})},
		status(types.SchemaVersionStatusPending),
		status(types.SchemaVersionStatusFailure),
		status(types.SchemaVersionStatusDeleting),
		{"nil-output", lookupReturns(nil, nil), same(dispatchWant{text: "Schema Found but status is ", fetchGSR: true})},
		notFound("not-found=schema", schemaMissing, 1, 0),
		notFound("not-found=version", versionMissing, 0, 1),
		{"not-found=registry", lookupReturns(nil, registryMissing),
			same(dispatchWant{is: registryMissing, as: new(*types.EntityNotFoundException), text: "get schema by definition"})},
		{"not-found=nil-message", lookupReturns(nil, nilMessage),
			same(dispatchWant{is: nilMessage, as: new(*types.EntityNotFoundException)})},
		{"access-denied", lookupReturns(nil, denied), same(dispatchWant{is: denied, as: new(*types.AccessDeniedException)})},
		{"throttled", lookupReturns(nil, throttled), same(dispatchWant{is: throttled, code: "ThrottlingException"})},
		{"invalid-input", lookupReturns(nil, invalid), same(dispatchWant{is: invalid, as: new(*types.InvalidInputException)})},
		{"plain-error", lookupReturns(nil, plain), same(dispatchWant{is: plain, text: "schema not found"})},
	}

	var rows []dispatchRow
	for _, o := range outcomes {
		for _, auto := range []bool{false, true} {
			row := dispatchRow{name: fmt.Sprintf("lookup=%s/auto=%s", o.name, map[bool]string{false: "off", true: "on"}[auto]), auto: auto,
				lookup: o.lookup, want: o.want(auto)}
			// Only an expected write is scripted. Any other write fails.
			if row.want.creates > 0 {
				row.create = createReturns(&glue.CreateSchemaOutput{SchemaVersionId: aws.String(uuidN(3))}, nil)
			}
			if row.want.registers > 0 {
				row.register = registerReturns(&glue.RegisterSchemaVersionOutput{
					SchemaVersionId: aws.String(uuidN(3)), Status: types.SchemaVersionStatusAvailable}, nil)
			}
			rows = append(rows, row)
		}
	}
	return rows
}

// alreadyExistsHidden is an AlreadyExistsException whose text names neither
// the exception nor "already exists", so only a typed match sees it.
func alreadyExistsHidden() error {
	return &types.AlreadyExistsException{Message: aws.String("collision"), ErrorCodeOverride: aws.String("SchemaCollision")}
}

// writeRows are the auto-registration rows past a not-found lookup.
func writeRows() []dispatchRow {
	schemaMissing := lookupReturns(nil, notFoundWith(schemaNotFoundMsg))
	versionMissing := lookupReturns(nil, notFoundWith(schemaVersionNotFoundMsg))
	compat := &types.InvalidInputException{Message: aws.String("Schema is not compatible with the latest version: BACKWARD compatibility check failed")}
	adversarial := &types.InvalidInputException{Message: aws.String("Field name already exists in another schema")}
	denied, throttled := newAccessDeniedError(), newThrottlingError()
	registerFailed := errors.New("register failed")
	available := types.SchemaVersionStatusAvailable
	registered := registerReturns(&glue.RegisterSchemaVersionOutput{SchemaVersionId: aws.String(uuidN(4)), Status: available}, nil)
	noID := registerReturns(&glue.RegisterSchemaVersionOutput{Status: available}, nil)

	rows := []dispatchRow{
		{name: "create=nil-version-id", lookup: schemaMissing, create: createReturns(&glue.CreateSchemaOutput{}, nil),
			want: dispatchWant{creates: 1, text: "CreateSchema returned no SchemaVersionId"}},
		{name: "create=nil-output", lookup: schemaMissing, create: createReturns(nil, nil),
			want: dispatchWant{creates: 1, text: "CreateSchema returned no SchemaVersionId"}},
		{name: "create=invalid-input-compatibility", lookup: schemaMissing, create: createReturns(nil, compat),
			want: dispatchWant{creates: 1, is: compat, as: new(*types.InvalidInputException), text: "compatibility"}},
		{name: "create=invalid-input-already-exists-text", lookup: schemaMissing, create: createReturns(nil, adversarial),
			want: dispatchWant{creates: 1, is: adversarial, as: new(*types.InvalidInputException), text: "failed to create schema"}},
		{name: "create=access-denied", lookup: schemaMissing, create: createReturns(nil, denied),
			want: dispatchWant{creates: 1, is: denied, as: new(*types.AccessDeniedException)}},
		{name: "create=throttled", lookup: schemaMissing, create: createReturns(nil, throttled),
			want: dispatchWant{creates: 1, is: throttled, code: "ThrottlingException"}},
		{name: "register=error", lookup: versionMissing, register: registerReturns(nil, registerFailed),
			want: dispatchWant{registers: 1, is: registerFailed, text: "failed to register schema version"}},
		{name: "register=nil-version-id", lookup: versionMissing, register: noID,
			want: dispatchWant{registers: 1, text: "no schema version ID returned"}},
		{name: "register=nil-output", lookup: versionMissing, register: registerReturns(nil, nil),
			want: dispatchWant{registers: 1, text: "no schema version ID returned"}},
	}
	for i := range rows {
		prefix := "lookup=not-found=schema/auto=on/"
		if rows[i].register != nil {
			prefix = "lookup=not-found=version/auto=on/"
		}
		rows[i].name, rows[i].auto = prefix+rows[i].name, true
	}

	// CreateSchema loses a race: the typed AlreadyExistsException leads to a
	// register, whatever its text.
	for _, ae := range []struct {
		name string
		err  error
	}{
		{"already-exists-message", &types.AlreadyExistsException{Message: aws.String("Schema already exists")}},
		{"already-exists-code-override", alreadyExistsHidden()},
	} {
		for _, reg := range []struct {
			name string
			fn   registerFn
			want dispatchWant
		}{
			{"available", registered, dispatchWant{id: uuidN(4), creates: 1, registers: 1}},
			{"error", registerReturns(nil, registerFailed),
				dispatchWant{creates: 1, registers: 1, is: registerFailed, text: "failed to register schema version"}},
			{"nil-version-id", noID, dispatchWant{creates: 1, registers: 1, text: "no schema version ID returned"}},
		} {
			rows = append(rows, dispatchRow{
				name: fmt.Sprintf("lookup=not-found=schema/auto=on/create=%s/register=%s", ae.name, reg.name),
				auto: true, lookup: schemaMissing, create: createReturns(nil, ae.err), register: reg.fn, want: reg.want,
			})
		}
	}
	return rows
}

// newScriptedEncoder builds an encoder over s through the test seam.
func newScriptedEncoder(t *testing.T, s *gluefake.Scripted, opts ...testOption) *GsrEncoder {
	t.Helper()
	enc, err := NewGsrEncoderForTest(s, buildTestOptions(opts).enc)
	require.NoError(t, err)
	return enc
}

// checkDispatchErr checks the error-chain columns of a row.
func checkDispatchErr(t *testing.T, name string, err error, w dispatchWant) {
	t.Helper()
	require.Error(t, err, name)
	if w.is != nil {
		require.ErrorIs(t, err, w.is, "%s: the cause must pass through", name)
	}
	if w.as != nil {
		require.True(t, errors.As(err, w.as), "%s: errors.As(%T) on %v", name, w.as, err)
	}
	if w.code != "" {
		var apiErr smithy.APIError
		require.True(t, errors.As(err, &apiErr), "%s: smithy.APIError must be in the chain", name)
		require.Equal(t, w.code, apiErr.ErrorCode(), name)
	}
	if w.text != "" {
		require.Contains(t, err.Error(), w.text, name)
	}
}

// TestFetchDispatch is the product of lookup outcome x auto-registration plus
// the write outcomes past a not-found lookup. Each entry point of each row
// runs on its own scripted fake and encoder.
func TestFetchDispatch(t *testing.T) {
	t.Run("fixture/already-exists-code-override", func(t *testing.T) {
		err := alreadyExistsHidden()
		require.NotContains(t, err.Error(), "AlreadyExistsException", "the override must hide the exception name")
		require.NotContains(t, err.Error(), "already exists", "the message must miss the legacy substring")
	})

	for _, r := range append(lookupRows(), writeRows()...) {
		fixture := func(t *testing.T) (*gluefake.Scripted, *GsrEncoder) {
			s := &gluefake.Scripted{
				OnGetSchemaByDefinition:    r.lookup,
				OnCreateSchema:             r.create,
				OnRegisterSchemaVersion:    r.register,
				OnPutSchemaVersionMetadata: gluefake.AcceptsMetadata,
			}
			opts := []testOption{withCompression("NONE")}
			if r.auto {
				opts = append(opts, withAutoRegister())
			}
			return s, newScriptedEncoder(t, s, opts...)
		}
		counts := func(t *testing.T, name string, s *gluefake.Scripted) {
			t.Helper()
			require.Equal(t, 1, s.Count("GetSchemaByDefinition"), "%s: lookups", name)
			require.Equal(t, r.want.creates, s.Count("CreateSchema"), "%s: CreateSchema calls", name)
			require.Equal(t, r.want.registers, s.Count("RegisterSchemaVersion"), "%s: RegisterSchemaVersion calls", name)
		}

		t.Run(r.name, func(t *testing.T) {
			t.Run("entry=fetch", func(t *testing.T) {
				name := r.name + "/entry=fetch"
				s, enc := fixture(t)
				id, err := enc.getSchemaVersionIdByDefinition(dispatchDef, "orders", "JSON", "orders-topic")
				counts(t, name, s)
				cached, found := enc.schemaCache.Get(encoderCacheKey("orders", "JSON", dispatchDef))
				if r.want.id == "" {
					checkDispatchErr(t, name, err, r.want)
					require.Equal(t, r.want.fetchGSR, errors.Is(err, ErrGSR), "%s: ErrGSR below Encode", name)
					require.False(t, found, "%s: a failed fetch must not fill the cache", name)
					return
				}
				require.NoError(t, err, name)
				require.Equal(t, r.want.id, id, name)
				require.True(t, found, "%s: the cache must hold the version", name)
				require.NotNil(t, cached, "%s: cached entry", name)
				require.Equal(t, r.want.id, cached.(*Schema).SchemaVersionID, "%s: cached version id", name)
			})
			t.Run("entry=encode", func(t *testing.T) {
				name := r.name + "/entry=encode"
				s, enc := fixture(t)
				frame, err := enc.Encode([]byte("hello"), "orders-topic",
					&Schema{SchemaName: "orders", DataFormat: "JSON", SchemaDefinition: dispatchDef})
				counts(t, name, s)
				if r.want.id == "" {
					checkDispatchErr(t, name, err, r.want)
					require.ErrorIs(t, err, ErrGSR, name)
					require.Contains(t, err.Error(), "failed to get schema", name)
					return
				}
				require.NoError(t, err, name)
				require.Equal(t, r.want.id, wire.Parse(t, frame).VersionID, "%s: frame version id", name)
			})
		})
	}
}

// Helpers shared with other test files of the package.

// newEncoderWithMock builds an encoder wired with a MockGlueClient and a
// fresh in-memory cache. Mirrors the pattern in singleflight_test.go.
func newEncoderWithMock(t *testing.T, autoRegister bool) (*GsrEncoder, *MockGlueClient) {
	t.Helper()
	mockClient := &MockGlueClient{}
	cache, err := NewCache(DefaultCacheTTLMillis)
	require.NoError(t, err)
	enc := &GsrEncoder{
		client:                        mockClient,
		registryName:                  "test-registry",
		schemaCache:                   cache,
		schemaAutoRegistrationEnabled: autoRegister,
	}
	return enc, mockClient
}

func notFoundWith(msg string) error {
	return &types.EntityNotFoundException{Message: aws.String(msg)}
}

func ptrInt64(v int64) *int64 { return &v }
