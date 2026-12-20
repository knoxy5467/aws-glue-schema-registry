package gsrserde

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/gluefake"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/internal/testkit/wire"
)

// pausingGlue pauses GetSchemaVersion after the wrapper has admitted the call
// and before it returns, and records whether the call began after Close.
type pausingGlue struct {
	GlueClient
	entered       chan struct{}
	release       chan struct{}
	closeReturned *atomic.Bool
	startedLate   atomic.Bool
	calls         atomic.Int32
}

func (p *pausingGlue) GetSchemaVersion(ctx context.Context, in *glue.GetSchemaVersionInput, optFns ...func(*glue.Options)) (*glue.GetSchemaVersionOutput, error) {
	p.calls.Add(1)
	if p.closeReturned.Load() {
		p.startedLate.Store(true)
	}
	p.entered <- struct{}{}
	<-p.release
	return &glue.GetSchemaVersionOutput{}, nil
}

// A request is admitted and paused at the Glue boundary. Close must not
// return until the request is released, and a request made after Close
// returns must not reach Glue.
func TestClosableClient_CloseWaitsForAdmittedCall(t *testing.T) {
	var gate closeGate
	var closeReturned atomic.Bool
	fake := &pausingGlue{
		entered:       make(chan struct{}, 1),
		release:       make(chan struct{}),
		closeReturned: &closeReturned,
	}
	client := newClosableClient(fake, &gate)

	callDone := make(chan error, 1)
	go func() {
		_, err := client.GetSchemaVersion(context.Background(), &glue.GetSchemaVersionInput{})
		callDone <- err
	}()
	<-fake.entered // admitted, paused before Glue returns

	closeDone := make(chan struct{})
	go func() {
		gate.close()
		closeReturned.Store(true)
		close(closeDone)
	}()

	select {
	case <-closeDone:
		t.Fatal("close returned while an admitted call was still running")
	case <-time.After(100 * time.Millisecond):
	}

	close(fake.release)
	require.NoError(t, <-callDone)
	select {
	case <-closeDone:
	case <-time.After(5 * time.Second):
		t.Fatal("close did not return after the admitted call finished")
	}

	_, err := client.GetSchemaVersion(context.Background(), &glue.GetSchemaVersionInput{})
	require.ErrorIs(t, err, ErrClosed)
	require.EqualValues(t, 1, fake.calls.Load())
	require.False(t, fake.startedLate.Load())
}

// Many callers race one Close. No Glue call may begin after Close returned.
func TestClosableClient_NoGlueCallStartsAfterCloseReturns(t *testing.T) {
	var gate closeGate
	var closeReturned atomic.Bool
	fake := &pausingGlue{
		entered:       make(chan struct{}, 64),
		release:       make(chan struct{}),
		closeReturned: &closeReturned,
	}
	close(fake.release)
	client := newClosableClient(fake, &gate)

	stop := make(chan struct{})
	done := make(chan struct{})
	for i := 0; i < 8; i++ {
		go func() {
			defer func() { done <- struct{}{} }()
			for {
				select {
				case <-stop:
					return
				default:
				}
				_, _ = client.GetSchemaVersion(context.Background(), &glue.GetSchemaVersionInput{})
				select {
				case <-fake.entered:
				default:
				}
			}
		}()
	}
	time.Sleep(20 * time.Millisecond)
	gate.close()
	closeReturned.Store(true)
	time.Sleep(20 * time.Millisecond)
	close(stop)
	for i := 0; i < 8; i++ {
		<-done
	}
	require.False(t, fake.startedLate.Load())
}

// scriptEveryMethod gives every method of the fake a function. A nil failure
// makes each function return a fresh output of the method's type, which the
// map holds by method name. A non-nil failure makes each function return a nil
// output and that error.
func scriptEveryMethod(t *testing.T, s *gluefake.Scripted, methods []reflect.Method, failure error) map[string]reflect.Value {
	t.Helper()
	outs := map[string]reflect.Value{}
	v := reflect.ValueOf(s).Elem()
	for _, m := range methods {
		f := v.FieldByName("On" + m.Name)
		require.True(t, f.IsValid(), "the fake has no On%s", m.Name)
		out := reflect.New(f.Type().Out(0).Elem())
		outs[m.Name] = out
		f.Set(reflect.MakeFunc(f.Type(), func([]reflect.Value) []reflect.Value {
			if failure != nil {
				return []reflect.Value{reflect.Zero(f.Type().Out(0)), reflect.ValueOf(&failure).Elem()}
			}
			return []reflect.Value{out, reflect.Zero(f.Type().Out(1))}
		}))
	}
	return outs
}

// TestClosableClient_GateCoversEveryMethod finds the methods of GlueClient by
// reflection, so a method added later is covered. An open gate passes the
// call and its result through, and passes a delegate error through as the
// same error value with a nil output. A closed gate returns ErrClosed and
// never calls the delegate.
func TestClosableClient_GateCoversEveryMethod(t *testing.T) {
	iface := reflect.TypeOf((*GlueClient)(nil)).Elem()
	methods := make([]reflect.Method, iface.NumMethod())
	for i := range methods {
		methods[i] = iface.Method(i)
	}
	require.Len(t, methods, 7, "GlueClient methods")
	call := func(client GlueClient, m reflect.Method) (reflect.Value, error) {
		in := reflect.New(m.Type.In(1).Elem())
		res := reflect.ValueOf(client).MethodByName(m.Name).Call([]reflect.Value{reflect.ValueOf(context.Background()), in})
		err, _ := res[1].Interface().(error)
		return res[0], err
	}
	for _, m := range methods {
		for _, closed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/closed=%t", m.Name, closed), func(t *testing.T) {
				fake := &gluefake.Scripted{}
				outs := scriptEveryMethod(t, fake, methods, nil)
				var gate closeGate
				client := newClosableClient(fake, &gate)
				if closed {
					gate.close()
				}
				out, err := call(client, m)
				if closed {
					assert.ErrorIs(t, err, ErrClosed)
					assert.ErrorIs(t, err, ErrGSR)
					assert.True(t, out.IsNil(), "no output from a closed gate")
					assert.Zero(t, fake.Count(m.Name), "a closed gate must not call Glue")
					return
				}
				require.NoError(t, err, "an open gate passes the call")
				assert.Same(t, outs[m.Name].Interface(), out.Interface(), "the delegate's output passes through")
				assert.Equal(t, 1, fake.Count(m.Name), "one delegate call")
			})
		}
		t.Run(m.Name+"/closed=false/delegate-error", func(t *testing.T) {
			failure := errors.New("glue " + m.Name + " failed")
			fake := &gluefake.Scripted{}
			scriptEveryMethod(t, fake, methods, failure)
			var gate closeGate
			client := newClosableClient(fake, &gate)
			out, err := call(client, m)
			require.Error(t, err, "an open gate passes the delegate error")
			assert.Same(t, failure, err, "the delegate's error value passes through unchanged")
			assert.NotErrorIs(t, err, ErrClosed, "an open gate is not a closed gate")
			assert.True(t, out.IsNil(), "the delegate's nil output passes through")
			assert.Equal(t, 1, fake.Count(m.Name), "one delegate call")
		})
	}
}

// closedAPICall is one public call of the encoder or the decoder.
type closedAPICall struct {
	name string
	call func(enc *GsrEncoder, dec *GsrDecoder) error
}

var closedAPICalls = []closedAPICall{
	{"Encode", func(enc *GsrEncoder, _ *GsrDecoder) error {
		_, err := enc.Encode([]byte(`{}`), "topic", &Schema{SchemaName: "orders", DataFormat: "JSON", SchemaDefinition: opaqueDefinition})
		return err
	}},
	{"QuerySchemaVersionMetadata", func(enc *GsrEncoder, _ *GsrDecoder) error {
		_, err := enc.QuerySchemaVersionMetadata(context.Background(), uuidN(1))
		return err
	}},
	{"QuerySchemaTags", func(enc *GsrEncoder, _ *GsrDecoder) error {
		_, err := enc.QuerySchemaTags(context.Background(), opaqueDefinition, "orders")
		return err
	}},
	{"Decode", func(_ *GsrEncoder, dec *GsrDecoder) error { _, err := dec.Decode(closedFrame); return err }},
	{"DecodeSchema", func(_ *GsrEncoder, dec *GsrDecoder) error { _, err := dec.DecodeSchema(closedFrame); return err }},
	{"DecodeWithSchema", func(_ *GsrEncoder, dec *GsrDecoder) error { _, _, err := dec.DecodeWithSchema(closedFrame); return err }},
}

// closedFrame names the version that newClosedAPIFixture seeds.
var closedFrame = append([]byte{wire.Version, wire.CompressionNone, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1}, `{}`...)

func newClosedAPIFixture(t *testing.T) (*GsrEncoder, *GsrDecoder, *gluefake.Fake) {
	t.Helper()
	fake := gluefake.New()
	fake.Seed("test-registry", "orders", opaqueDefinition, types.DataFormatJson, uuidN(1))
	enc, err := NewGsrEncoderForTest(fake, GsrEncoderOptions{RegistryName: "test-registry"})
	require.NoError(t, err, "encoder fixture")
	dec, err := NewGsrDecoderForTest(fake, GsrDecoderOptions{RegistryName: "test-registry"})
	require.NoError(t, err, "decoder fixture")
	return enc, dec, fake
}

// TestClosedAPI calls each public method before and after Close, with a cold
// cache and with a cache warmed by the same call before Close. Before Close
// the call succeeds. After Close it fails with ErrClosed and ErrGSR and makes
// no Glue call, even with a warm cache, because Close purges it.
func TestClosedAPI(t *testing.T) {
	for _, c := range closedAPICalls {
		for _, afterClose := range []bool{false, true} {
			for _, warm := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/after-close=%t/warm=%t", c.name, afterClose, warm), func(t *testing.T) {
					enc, dec, fake := newClosedAPIFixture(t)
					if warm {
						require.NoError(t, c.call(enc, dec), "warm-up call")
					}
					if !afterClose {
						require.NoError(t, c.call(enc, dec), "before Close")
						return
					}
					require.NoError(t, enc.Close(), "close encoder")
					require.NoError(t, dec.Close(), "close decoder")
					before := len(fake.Calls())
					err := c.call(enc, dec)
					assert.ErrorIs(t, err, ErrClosed)
					assert.ErrorIs(t, err, ErrGSR)
					assert.Equal(t, before, len(fake.Calls()), "no Glue call after Close")
				})
			}
		}
	}
}

// TestClosedAPI_CloseTwiceAndHeaderCheck closes each side twice, and checks
// that CanDecodeData still reads the header after Close.
func TestClosedAPI_CloseTwiceAndHeaderCheck(t *testing.T) {
	t.Run("encoder/close-twice", func(t *testing.T) {
		enc, _, _ := newClosedAPIFixture(t)
		require.NoError(t, enc.Close(), "first Close")
		assert.NoError(t, enc.Close(), "a second Close returns nil")
	})
	t.Run("decoder/close-twice", func(t *testing.T) {
		_, dec, _ := newClosedAPIFixture(t)
		require.NoError(t, dec.Close(), "first Close")
		assert.NoError(t, dec.Close(), "a second Close returns nil")
	})
	t.Run("decoder/CanDecodeData-after-close", func(t *testing.T) {
		_, dec, fake := newClosedAPIFixture(t)
		require.NoError(t, dec.Close(), "Close")
		assert.True(t, dec.CanDecodeData(closedFrame), "the header check needs no Glue call")
		assert.False(t, dec.CanDecodeData(closedFrame[:17]), "a short frame stays invalid")
		assert.Empty(t, fake.Calls(), "no Glue call")
	})
}
