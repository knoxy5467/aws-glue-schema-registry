// Unit tests of the launcher: NO real JVM is spawned. Local-mode startup is
// exercised via a fake commander that returns a canned PORT: line and a
// mini HTTP server that satisfies /health and /encode + /decode. The wire
// tests use a recording HTTP transport instead of a server. The fakes live in
// sidecar_fakes_test.go.
//
// Container mode is NOT tested here: it needs Docker, which only the integration
// tests use.

package javasidecar

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestModeFromEnv(t *testing.T) {
	cases := []struct {
		env     string
		want    Mode
		wantErr bool
	}{
		{"", ModeLocal, false},
		{"local", ModeLocal, false},
		{"LOCAL", ModeLocal, false},
		{"container", ModeContainer, false},
		{"CONTAINER", ModeContainer, false},
		{" local ", ModeLocal, false},
		{"bogus", ModeLocal, true},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("env=%q", tc.env), func(t *testing.T) {
			t.Setenv("GSR_INTEROP_MODE", tc.env)
			got, err := ModeFromEnv()
			if (err != nil) != tc.wantErr {
				t.Fatalf("wantErr=%v err=%v", tc.wantErr, err)
			}
			if !tc.wantErr && got != tc.want {
				t.Errorf("got %v want %v", got, tc.want)
			}
		})
	}
}

func TestLocalLauncher_InvokesJavaWithExpectedArgs(t *testing.T) {
	port, shutdown := minimalSidecarHTTP(t)
	defer shutdown()

	tmpJar := writeFakeJar(t)
	fc := &fakeCommander{
		stdout: fmt.Sprintf("PORT: %d\n", port),
	}
	mode := ModeLocal

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	sc, err := New(ctx, Options{
		Mode:         &mode,
		JarPath:      tmpJar,
		JavaBinary:   "fake-java",
		StartTimeout: 2 * time.Second,
		commander:    fc,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer sc.Stop(ctx)

	fc.mu.Lock()
	bin := fc.calledBin
	args := append([]string(nil), fc.calledArg...)
	started := fc.started
	fc.mu.Unlock()

	if !started {
		t.Errorf("commander Start was not invoked")
	}
	if bin != "fake-java" {
		t.Errorf("bin = %q, want fake-java", bin)
	}
	wantArgs := []string{"-jar", tmpJar, "--port=0"}
	if len(args) != len(wantArgs) {
		t.Fatalf("args = %v, want %v", args, wantArgs)
	}
	for i := range wantArgs {
		if args[i] != wantArgs[i] {
			t.Errorf("arg[%d] = %q, want %q", i, args[i], wantArgs[i])
		}
	}
	if !strings.HasPrefix(sc.BaseURL(), "http://127.0.0.1:") {
		t.Errorf("baseURL = %q, want loopback URL", sc.BaseURL())
	}
}

func TestLocalLauncher_EncodeDecodeRoundtrip(t *testing.T) {
	port, shutdown := minimalSidecarHTTP(t)
	defer shutdown()

	tmpJar := writeFakeJar(t)
	fc := &fakeCommander{stdout: fmt.Sprintf("PORT: %d\n", port)}
	mode := ModeLocal

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	sc, err := New(ctx, Options{
		Mode:         &mode,
		JarPath:      tmpJar,
		StartTimeout: 2 * time.Second,
		commander:    fc,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer sc.Stop(ctx)

	framed, err := sc.Encode(ctx, EncodeRequest{
		Format:          "AVRO",
		Schema:          `{"type":"string"}`,
		SchemaName:      "s",
		SchemaVersionID: "00000000-0000-0000-0000-000000000000",
		Payload:         []byte("hi"),
	})
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	if len(framed) != 20 { // 18 stub header + "hi"
		t.Errorf("framed length = %d, want 20", len(framed))
	}
	resp, err := sc.Decode(ctx, framed)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if string(resp.Payload) != "hi" {
		t.Errorf("payload = %q, want %q", resp.Payload, "hi")
	}
	if resp.SchemaName != "fake-schema" {
		t.Errorf("schemaName = %q", resp.SchemaName)
	}
}

func TestContainerStub_RefusesWithoutIntegrationTag(t *testing.T) {
	// On the non-integration build, startContainerStub is the active
	// implementation. We assert it returns an explicit error rather than
	// silently dropping back to local mode.
	_, err := startContainerStub()
	if err == nil {
		t.Fatal("expected error from container stub")
	}
	if !strings.Contains(err.Error(), "container mode") {
		t.Errorf("stub error = %v, want mention of container mode", err)
	}
}

// wantError fails unless err is non-nil with exactly this text.
func wantError(t *testing.T, err error, text string) {
	t.Helper()
	if err == nil {
		t.Fatalf("err = nil, want %q", text)
	}
	if got := err.Error(); got != text {
		t.Errorf("err = %q, want %q", got, text)
	}
}

// wantErrorHas fails unless err is non-nil and holds every part.
func wantErrorHas(t *testing.T, err error, parts ...string) {
	t.Helper()
	if err == nil {
		t.Fatalf("err = nil, want it to hold %q", parts)
	}
	for _, part := range parts {
		if !strings.Contains(err.Error(), part) {
			t.Errorf("err = %q, want it to hold %q", err.Error(), part)
		}
	}
}

// bodyKeys lists the keys of a request body in order.
func bodyKeys(body map[string]any) []string {
	return slices.Sorted(maps.Keys(body))
}

var (
	errTransport = errors.New("transport down")

	// The request of each endpoint, and the body that each one must send.
	frameUUID   = []byte("0123456789abcdef")
	decodeFrame = slices.Concat([]byte{0x03, 0x00}, frameUUID, []byte("hi"))
	encodeFixt  = EncodeRequest{Format: "JSON", Schema: `{"type":"string"}`, SchemaName: "s", SchemaVersionID: "v-1", Payload: []byte("hi")}
	produceFixt = KafkaProduceRequest{Format: "AVRO", Schema: `{"type":"record"}`, SchemaName: "s", Record: map[string]any{"fields": map[string]any{"id": 1}}, Compression: "ZLIB", Bootstrap: "b:9092", Topic: "t"}
	consumeFixt = KafkaConsumeRequest{Bootstrap: "b:9092", Topic: "t", Format: "AVRO"}
	encodeBody  = map[string]any{"format": "JSON", "schema": `{"type":"string"}`, "schemaName": "s", "schemaVersionId": "v-1", "payload": "aGk=", "compression": "NONE"}
	decodeBody  = map[string]any{"bytes": base64.StdEncoding.EncodeToString(decodeFrame)}
	produceBody = map[string]any{"format": "AVRO", "schema": `{"type":"record"}`, "schemaName": "s", "record": map[string]any{"fields": map[string]any{"id": float64(1)}}, "compression": "ZLIB", "bootstrap": "b:9092", "topic": "t"}
	consumeBody = map[string]any{"bootstrap": "b:9092", "topic": "t", "format": "AVRO"}
	bgCtx       = context.Background()
)

// wireEndpoint is one HTTP endpoint of the sidecar client. call returns the
// output, and whether that output is the zero value.
type wireEndpoint struct {
	name, path string
	call       func(*Sidecar) (out any, zero bool, err error)
	sent       map[string]any
	// ok is a valid 200 body and want is the output it maps to.
	ok   string
	want any
	// badBase64 is a 200 body with bad base64, and the text it gives. The
	// consume endpoint has no base64 field, so it leaves them empty.
	badBase64, badBase64Err string
}

var wireEndpoints = []wireEndpoint{{
	name: "Encode", path: "/encode", sent: encodeBody,
	call: func(sc *Sidecar) (any, bool, error) {
		out, err := sc.Encode(bgCtx, encodeFixt)
		return out, out == nil, err
	},
	ok: `{"bytes":"aGk="}`, want: []byte("hi"),
	badBase64: `{"bytes":"!!!"}`, badBase64Err: "javasidecar: decode response bytes: illegal base64 data at input byte 0",
}, {
	name: "Decode", path: "/decode", sent: decodeBody,
	call: func(sc *Sidecar) (any, bool, error) {
		out, err := sc.Decode(bgCtx, decodeFrame)
		return out, out == nil, err
	},
	ok:        `{"payload":"aGk=","schemaVersionId":"v","schemaName":"n","schemaDefinition":"d","dataFormat":"JSON"}`,
	want:      &DecodeResponse{Payload: []byte("hi"), SchemaVersionID: "v", SchemaName: "n", SchemaDefinition: "d", DataFormat: "JSON"},
	badBase64: `{"payload":"!!!"}`, badBase64Err: "javasidecar: decode response payload: illegal base64 data at input byte 0",
}, {
	name: "KafkaProduce", path: "/kafka-produce", sent: produceBody,
	call: func(sc *Sidecar) (any, bool, error) {
		out, err := sc.KafkaProduce(bgCtx, produceFixt)
		return out, out == nil, err
	},
	ok:        `{"schemaVersionId":"v","bytes":"AwA=","offset":7,"partition":3}`,
	want:      &KafkaProduceResponse{SchemaVersionID: "v", Bytes: []byte{3, 0}, Offset: 7, Partition: 3},
	badBase64: `{"bytes":"!!!"}`, badBase64Err: "javasidecar: decode produced bytes: illegal base64 data at input byte 0",
}, {
	name: "KafkaConsume", path: "/kafka-consume", sent: consumeBody,
	call: func(sc *Sidecar) (any, bool, error) {
		out, err := sc.KafkaConsume(bgCtx, consumeFixt)
		return out, out == nil, err
	},
	ok: `{"schemaVersionId":"v","dataFormat":"AVRO","schemaDefinition":"d","schemaArn":"arn:test","record":{"fields":{"a":1}}}`,
	want: &KafkaConsumeResponse{SchemaVersionID: "v", DataFormat: "AVRO", SchemaDefinition: "d", SchemaArn: "arn:test",
		Record: map[string]any{"fields": map[string]any{"a": float64(1)}}},
}}

// wireOutcome is what the server side does. errText gives the exact error
// text for an endpoint, or "" when the call must succeed.
type wireOutcome struct {
	name    string
	reply   func(wireEndpoint) func(*http.Request) (*http.Response, error)
	errText func(wireEndpoint) string
	is      error
}

var wireOutcomes = []wireOutcome{{
	name:  "200-valid",
	reply: func(ep wireEndpoint) func(*http.Request) (*http.Response, error) { return respond(200, ep.ok) },
}, {
	name: "400-with-body",
	reply: func(wireEndpoint) func(*http.Request) (*http.Response, error) {
		return respond(400, "  bad request \n")
	},
	errText: func(ep wireEndpoint) string { return "javasidecar: POST " + ep.path + " -> 400: bad request" },
}, {
	name:    "500-with-body",
	reply:   func(wireEndpoint) func(*http.Request) (*http.Response, error) { return respond(500, "boom\n") },
	errText: func(ep wireEndpoint) string { return "javasidecar: POST " + ep.path + " -> 500: boom" },
}, {
	name:    "200-not-json",
	reply:   func(wireEndpoint) func(*http.Request) (*http.Response, error) { return respond(200, "<html>") },
	errText: func(wireEndpoint) string { return "invalid character '<' looking for beginning of value" },
}, {
	name:    "200-bad-base64",
	reply:   func(ep wireEndpoint) func(*http.Request) (*http.Response, error) { return respond(200, ep.badBase64) },
	errText: func(ep wireEndpoint) string { return ep.badBase64Err },
}, {
	name: "transport-error",
	reply: func(wireEndpoint) func(*http.Request) (*http.Response, error) {
		return func(*http.Request) (*http.Response, error) { return nil, errTransport }
	},
	errText: func(ep wireEndpoint) string {
		return `javasidecar: POST ` + ep.path + `: Post "http://sidecar.invalid` + ep.path + `": transport down`
	},
	is: errTransport,
}, {
	name: "body-close-error",
	reply: func(ep wireEndpoint) func(*http.Request) (*http.Response, error) {
		return func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Body: closeFailBody{strings.NewReader(ep.ok)}}, nil
		}
	},
	errText: func(ep wireEndpoint) string { return "javasidecar: close " + ep.path + " response body: close failed" },
	is:      errCloseFailed,
}}

// TestWire_EndpointByOutcome crosses the four endpoints with seven server
// outcomes. The consume endpoint has no base64 field, so 27 cells run, not
// 28. Each cell checks the one request that went out and the result that
// came back. A failed call returns the zero output.
func TestWire_EndpointByOutcome(t *testing.T) {
	for _, ep := range wireEndpoints {
		for _, oc := range wireOutcomes {
			if oc.name == "200-bad-base64" && ep.badBase64 == "" {
				continue
			}
			t.Run(ep.name+"/"+oc.name, func(t *testing.T) {
				w := newWireSeam(t, oc.reply(ep))
				out, zero, err := ep.call(w.Sidecar)

				sent := w.requests()
				if len(sent) != 1 {
					t.Fatalf("requests = %d, want 1", len(sent))
				}
				if got := sent[0]; got.method != http.MethodPost || got.path != ep.path || got.contentType != "application/json" {
					t.Errorf("request = %s %s %q, want POST %s application/json", got.method, got.path, got.contentType, ep.path)
				}
				if !reflect.DeepEqual(sent[0].body, ep.sent) {
					t.Errorf("request body = %v, want %v", sent[0].body, ep.sent)
				}

				if oc.errText == nil {
					if err != nil {
						t.Fatalf("err = %v, want nil", err)
					}
					if !reflect.DeepEqual(out, ep.want) {
						t.Errorf("output = %#v, want %#v", out, ep.want)
					}
					return
				}
				wantError(t, err, oc.errText(ep))
				if oc.is != nil && !errors.Is(err, oc.is) {
					t.Errorf("errors.Is(err, %v) = false, want true", oc.is)
				}
				if !zero {
					t.Errorf("output = %#v, want the zero value on error", out)
				}
			})
		}
	}
}

// TestCompression_ByEndpointAndInput crosses the two endpoints that take a
// compression with seven inputs. The input is upper-cased and has no trim,
// so " zlib" is refused like "gzip", before any request goes out.
func TestCompression_ByEndpointAndInput(t *testing.T) {
	endpoints := []struct {
		name string
		call func(sc *Sidecar, compression string) error
	}{{"Encode", func(sc *Sidecar, c string) error {
		req := encodeFixt
		req.Compression = c
		_, err := sc.Encode(bgCtx, req)
		return err
	}}, {"KafkaProduce", func(sc *Sidecar, c string) error {
		req := produceFixt
		req.Compression = c
		_, err := sc.KafkaProduce(bgCtx, req)
		return err
	}}}
	inputs := []struct{ in, sent string }{
		{"", "NONE"}, {"none", "NONE"}, {"NONE", "NONE"}, {"zlib", "ZLIB"}, {"ZLIB", "ZLIB"}, {"gzip", ""}, {" zlib", ""},
	}
	for _, ep := range endpoints {
		for _, tc := range inputs {
			t.Run(fmt.Sprintf("%s/%q", ep.name, tc.in), func(t *testing.T) {
				w := newWireSeam(t, respond(200, `{}`))
				err := ep.call(w.Sidecar, tc.in)
				sent := w.requests()
				if tc.sent == "" {
					wantError(t, err, fmt.Sprintf("javasidecar: unsupported compression %q (want NONE or ZLIB)", tc.in))
					if len(sent) != 0 {
						t.Errorf("requests = %d, want none for a refused compression", len(sent))
					}
					return
				}
				if err != nil {
					t.Fatalf("err = %v, want nil", err)
				}
				if len(sent) != 1 || sent[0].body["compression"] != tc.sent {
					t.Errorf("sent = %v, want one request with compression %q", sent, tc.sent)
				}
			})
		}
	}
}

// TestOptionalFields_SentExactlyWhenSet crosses the optional fields of the
// two Kafka endpoints. A body key is present exactly when its field is
// non-zero. Two guard rows send nothing.
func TestOptionalFields_SentExactlyWhenSet(t *testing.T) {
	flag := func(on bool) string {
		if on {
			return "set"
		}
		return "unset"
	}
	for _, region := range []bool{false, true} {
		for _, compat := range []bool{false, true} {
			t.Run(fmt.Sprintf("KafkaProduce/region=%s/compatibility=%s", flag(region), flag(compat)), func(t *testing.T) {
				req, want := produceFixt, maps.Clone(produceBody)
				if region {
					req.Region, want["region"] = "us-west-2", "us-west-2"
				}
				if compat {
					req.Compatibility, want["compatibility"] = "BACKWARD", "BACKWARD"
				}
				w := newWireSeam(t, respond(200, `{}`))
				if _, err := w.KafkaProduce(bgCtx, req); err != nil {
					t.Fatalf("err = %v, want nil", err)
				}
				if got := w.requests(); len(got) != 1 || !reflect.DeepEqual(got[0].body, want) {
					t.Errorf("sent = %v, want one request with keys %v", got, bodyKeys(want))
				}
			})
		}
	}
	for _, group := range []bool{false, true} {
		for _, region := range []bool{false, true} {
			for _, timeout := range []bool{false, true} {
				t.Run(fmt.Sprintf("KafkaConsume/groupId=%s/region=%s/timeoutMs=%s", flag(group), flag(region), flag(timeout)), func(t *testing.T) {
					req, want := consumeFixt, maps.Clone(consumeBody)
					if group {
						req.GroupID, want["groupId"] = "g-1", "g-1"
					}
					if region {
						req.Region, want["region"] = "us-west-2", "us-west-2"
					}
					if timeout {
						req.TimeoutMs, want["timeoutMs"] = 5000, float64(5000)
					}
					w := newWireSeam(t, respond(200, `{}`))
					if _, err := w.KafkaConsume(bgCtx, req); err != nil {
						t.Fatalf("err = %v, want nil", err)
					}
					if got := w.requests(); len(got) != 1 || !reflect.DeepEqual(got[0].body, want) {
						t.Errorf("sent = %v, want one request with keys %v", got, bodyKeys(want))
					}
				})
			}
		}
	}
	t.Run("KafkaProduce/record=nil", func(t *testing.T) {
		req := produceFixt
		req.Record = nil
		w := newWireSeam(t, respond(200, `{}`))
		_, err := w.KafkaProduce(bgCtx, req)
		wantError(t, err, "javasidecar: KafkaProduceRequest.Record must not be nil")
		if got := w.requests(); len(got) != 0 {
			t.Errorf("requests = %d, want none", len(got))
		}
	})
	t.Run("KafkaConsume/format=empty", func(t *testing.T) {
		req := consumeFixt
		req.Format = ""
		w := newWireSeam(t, respond(200, `{}`))
		_, err := w.KafkaConsume(bgCtx, req)
		wantError(t, err, "javasidecar: KafkaConsumeRequest.Format must be set (AVRO|JSON|PROTOBUF)")
		if got := w.requests(); len(got) != 0 {
			t.Errorf("requests = %d, want none", len(got))
		}
	})
}

// TestResolveMode_OptionByEnv crosses Options.Mode with GSR_INTEROP_MODE. An
// explicit mode comes back as it is and ignores the environment. A nil mode
// follows the environment.
func TestResolveMode_OptionByEnv(t *testing.T) {
	local, container, unknown := ModeLocal, ModeContainer, Mode(99)
	options := []struct {
		name string
		mode *Mode
	}{{"nil", nil}, {"local", &local}, {"container", &container}, {"99", &unknown}}
	envs := []struct{ name, value string }{{"unset", ""}, {"container", "container"}, {"bogus", "bogus"}}
	fromEnv := map[string]struct {
		mode Mode
		err  string
	}{
		"unset":     {ModeLocal, ""},
		"container": {ModeContainer, ""},
		"bogus":     {ModeLocal, `javasidecar: unrecognized GSR_INTEROP_MODE="bogus"`},
	}
	for _, opt := range options {
		for _, env := range envs {
			t.Run(fmt.Sprintf("option=%s/env=%s", opt.name, env.name), func(t *testing.T) {
				t.Setenv("GSR_INTEROP_MODE", env.value)
				if env.name == "unset" {
					if err := os.Unsetenv("GSR_INTEROP_MODE"); err != nil {
						t.Fatalf("unset: %v", err)
					}
				}
				got, err := resolveMode(Options{Mode: opt.mode})
				wantMode, wantErr := fromEnv[env.name].mode, fromEnv[env.name].err
				if opt.mode != nil {
					wantMode, wantErr = *opt.mode, ""
				}
				if wantErr != "" {
					wantError(t, err, wantErr)
					return
				}
				if err != nil {
					t.Fatalf("err = %v, want nil", err)
				}
				if got != wantMode {
					t.Errorf("mode = %v, want %v", got, wantMode)
				}
			})
		}
	}
	t.Run("New/option=99", func(t *testing.T) {
		_, err := New(bgCtx, Options{Mode: &unknown})
		wantError(t, err, "javasidecar: unsupported mode unknown(99)")
	})
}

// TestLocalLauncher_JavaBinary crosses Options.JavaBinary with
// GSR_INTEROP_JAVA. The option wins over the environment, and "java" is the
// default.
func TestLocalLauncher_JavaBinary(t *testing.T) {
	rows := []struct{ option, env, want string }{
		{"", "", "java"}, {"", "env-java", "env-java"}, {"fake-java", "", "fake-java"}, {"fake-java", "env-java", "fake-java"},
	}
	for _, row := range rows {
		t.Run(fmt.Sprintf("option=%q/env=%q", row.option, row.env), func(t *testing.T) {
			t.Setenv("GSR_INTEROP_JAVA", row.env)
			port, shutdown := minimalSidecarHTTP(t)
			defer shutdown()
			fc := &fakeCommander{stdout: fmt.Sprintf("PORT: %d\n", port)}
			mode := ModeLocal
			ctx, cancel := context.WithTimeout(bgCtx, 5*time.Second)
			defer cancel()
			sc, err := New(ctx, Options{Mode: &mode, JarPath: writeFakeJar(t), JavaBinary: row.option, StartTimeout: 2 * time.Second, commander: fc})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			defer sc.Stop(ctx)
			fc.mu.Lock()
			defer fc.mu.Unlock()
			if fc.calledBin != row.want {
				t.Errorf("binary = %q, want %q", fc.calledBin, row.want)
			}
		})
	}
}

// startRow is one way for the launcher to start or to fail.
type startRow struct {
	name string
	// missingJar points JarPath at a file that does not exist.
	missingJar bool
	stdout     func(port int) string
	exit       bool
	startErr   error
	// health is what the port answers: "ok", "500", "refused" or "" for no
	// port at all.
	health      string
	timeout     time.Duration
	cancelAfter time.Duration
	// text is the parts that the error holds. An empty list means the start
	// must succeed.
	text []string
	is   error
	// commanded and waited are what the fake process must show when New
	// returns. A process that started and then failed must have been waited.
	commanded, waited bool
}

// TestStartup runs the ten ways that startLocal ends. Each row builds its
// own fake process and server, and the rows run in sequence.
func TestStartup(t *testing.T) {
	portLine := func(port int) string { return fmt.Sprintf("PORT: %d\n", port) }
	rows := []startRow{
		{name: "jar-missing", missingJar: true, text: []string{"jar not found"}},
		{name: "start-fails", startErr: errors.New("exec: no such file"), text: []string{"start java"}, commanded: true},
		{name: "port-abc", stdout: func(int) string { return "PORT: abc\n" }, text: []string{"parse port line"}, commanded: true, waited: true},
		{name: "eof-before-port", exit: true, text: []string{"jvm exited before printing PORT: line"}, commanded: true, waited: true},
		{name: "silence-timeout", timeout: 300 * time.Millisecond, text: []string{"timed out after", "waiting for PORT: line"}, commanded: true, waited: true},
		{name: "ctx-cancelled", timeout: 5 * time.Second, cancelAfter: 50 * time.Millisecond, is: context.Canceled, text: []string{"context canceled"}, commanded: true, waited: true},
		{name: "noise-then-port", stdout: func(p int) string { return "booting\nwarn: noise\n" + portLine(p) }, health: "ok", timeout: 2 * time.Second, commanded: true},
		{name: "port-health-200", stdout: portLine, health: "ok", timeout: 2 * time.Second, commanded: true},
		{name: "port-health-500", stdout: portLine, health: "500", timeout: 300 * time.Millisecond, text: []string{"never became healthy"}, commanded: true, waited: true},
		{name: "port-health-refused", stdout: portLine, health: "refused", timeout: 300 * time.Millisecond, text: []string{"never became healthy"}, commanded: true, waited: true},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			port := 0
			switch row.health {
			case "ok":
				p, shutdown := minimalSidecarHTTP(t)
				defer shutdown()
				port = p
			case "500":
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(500) }))
				defer srv.Close()
				port = srv.Listener.Addr().(*net.TCPAddr).Port
			case "refused":
				port = closedPort(t)
			}
			fc := &fakeCommander{startErr: row.startErr, exitAfterOutput: row.exit}
			if row.stdout != nil {
				fc.stdout = row.stdout(port)
			}
			jar := writeFakeJar(t)
			if row.missingJar {
				jar = "/does/not/exist/sidecar.jar"
			}
			ctx, cancel := context.WithCancel(bgCtx)
			defer cancel()
			if row.cancelAfter > 0 {
				time.AfterFunc(row.cancelAfter, cancel)
			}
			mode := ModeLocal
			sc, err := New(ctx, Options{Mode: &mode, JarPath: jar, StartTimeout: row.timeout, commander: fc})

			if fc.commanded() != row.commanded {
				t.Errorf("process requested = %v, want %v", fc.commanded(), row.commanded)
			}
			if fc.waited() != row.waited {
				t.Errorf("process waited = %v, want %v", fc.waited(), row.waited)
			}
			if len(row.text) > 0 {
				wantErrorHas(t, err, row.text...)
				if row.is != nil && !errors.Is(err, row.is) {
					t.Errorf("errors.Is(err, %v) = false, want true", row.is)
				}
				if sc != nil {
					t.Errorf("sidecar = %v, want nil on error", sc)
				}
				return
			}
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			if !strings.HasPrefix(sc.BaseURL(), "http://127.0.0.1:") {
				t.Errorf("baseURL = %q, want loopback URL", sc.BaseURL())
			}
			if err := sc.Stop(ctx); err != nil {
				t.Errorf("Stop: %v", err)
			}
			if !fc.waited() {
				t.Errorf("process waited after Stop = false, want true")
			}
		})
	}
}
