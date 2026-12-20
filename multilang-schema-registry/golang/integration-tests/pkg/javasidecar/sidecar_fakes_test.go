package javasidecar

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
)

// fakeCommander replays scripted stdout and stderr and skips spawning a real
// process. It satisfies commander.
type fakeCommander struct {
	mu        sync.Mutex
	calledBin string
	calledArg []string
	stdout    string
	stderr    string
	// startErr makes Start fail. exitAfterOutput closes stdout once the
	// script is written, as a JVM that died would.
	startErr        error
	exitAfterOutput bool
	started         bool
	waitCh          chan struct{}
}

func (f *fakeCommander) Command(_ context.Context, name string, args ...string) commandRun {
	f.mu.Lock()
	f.calledBin = name
	f.calledArg = append([]string(nil), args...)
	f.mu.Unlock()
	return &fakeCommandRun{owner: f}
}

// commanded reports whether New asked for a process at all.
func (f *fakeCommander) commanded() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calledBin != ""
}

// waited reports whether the process was waited, which releases its pipes.
func (f *fakeCommander) waited() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.waitCh == nil {
		return false
	}
	select {
	case <-f.waitCh:
		return true
	default:
		return false
	}
}

type fakeCommandRun struct {
	owner       *fakeCommander
	stdoutPipe  io.ReadCloser
	stderrPipe  io.ReadCloser
	stdoutWrite *io.PipeWriter
	stderrWrite *io.PipeWriter
}

func (r *fakeCommandRun) StdoutPipe() (io.ReadCloser, error) {
	pr, pw := io.Pipe()
	r.stdoutPipe, r.stdoutWrite = pr, pw
	return pr, nil
}

func (r *fakeCommandRun) StderrPipe() (io.ReadCloser, error) {
	pr, pw := io.Pipe()
	r.stderrPipe, r.stderrWrite = pr, pw
	return pr, nil
}

func (r *fakeCommandRun) Start() error {
	r.owner.mu.Lock()
	if r.owner.startErr != nil {
		r.owner.mu.Unlock()
		return r.owner.startErr
	}
	r.owner.started = true
	r.owner.waitCh = make(chan struct{})
	stdout, stderr, exit := r.owner.stdout, r.owner.stderr, r.owner.exitAfterOutput
	waitCh := r.owner.waitCh
	r.owner.mu.Unlock()
	go func() {
		_, _ = io.WriteString(r.stdoutWrite, stdout)
		_, _ = io.WriteString(r.stderrWrite, stderr)
		if !exit {
			// Stay open until Wait is called, as a long-running JVM does.
			<-waitCh
		}
		_ = r.stdoutWrite.Close()
		_ = r.stderrWrite.Close()
	}()
	return nil
}

func (r *fakeCommandRun) Process() *os.Process { return nil }
func (r *fakeCommandRun) PGroup() bool         { return false }

func (r *fakeCommandRun) Wait() error {
	r.owner.mu.Lock()
	wc := r.owner.waitCh
	r.owner.mu.Unlock()
	if wc != nil {
		select {
		case <-wc:
		default:
			close(wc)
		}
	}
	return nil
}

// minimalSidecarHTTP stands in for the JVM's HttpServer. It speaks /health
// and a trivial /encode + /decode that just round-trips the payload through
// base64, so the launcher's POST helpers can be exercised end-to-end.
func minimalSidecarHTTP(t *testing.T) (port int, shutdown func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/encode", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Payload string `json:"payload"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		// Echo: prepend an 18-byte stub header so the launcher's caller can
		// pretend it got a framed response.
		raw, _ := base64.StdEncoding.DecodeString(body.Payload)
		framed := append(make([]byte, 18), raw...)
		_ = json.NewEncoder(w).Encode(map[string]string{
			"bytes": base64.StdEncoding.EncodeToString(framed),
		})
	})
	mux.HandleFunc("/decode", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Bytes string `json:"bytes"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		raw, _ := base64.StdEncoding.DecodeString(body.Bytes)
		// Strip the 18-byte stub header.
		var payload []byte
		if len(raw) >= 18 {
			payload = raw[18:]
		}
		_ = json.NewEncoder(w).Encode(map[string]string{
			"payload":          base64.StdEncoding.EncodeToString(payload),
			"schemaVersionId":  "00000000-0000-0000-0000-000000000000",
			"schemaName":       "fake-schema",
			"schemaDefinition": "{}",
			"dataFormat":       "AVRO",
		})
	})
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()
	port = ln.Addr().(*net.TCPAddr).Port
	shutdown = func() {
		_ = srv.Close()
		_ = ln.Close()
	}
	return port, shutdown
}

// closedPort returns a loopback port that nothing listens on.
func closedPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	if err := ln.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}
	return port
}

func writeFakeJar(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	path := dir + "/fake-sidecar.jar"
	if err := os.WriteFile(path, []byte("not a real jar"), 0o644); err != nil {
		t.Fatalf("write fake jar: %v", err)
	}
	return path
}

// errCloseFailed is what a failing body Close returns.
var errCloseFailed = errors.New("close failed")

// closeFailBody is a response body whose Close always fails.
type closeFailBody struct{ io.Reader }

func (closeFailBody) Close() error { return errCloseFailed }

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// sentRequest is what the wire seam saw.
type sentRequest struct {
	method, path, contentType string
	body                      map[string]any
}

// wireSeam is a Sidecar whose HTTP client is a roundTripFunc. It records
// every request and answers with the response that reply builds.
type wireSeam struct {
	*Sidecar
	mu   sync.Mutex
	sent []sentRequest
}

// requests returns a copy of the requests seen so far.
func (w *wireSeam) requests() []sentRequest {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]sentRequest(nil), w.sent...)
}

// newWireSeam builds a fresh Sidecar and recorder for one row. reply gets
// the decoded request and returns the response, or an error for the
// transport.
func newWireSeam(t *testing.T, reply func(*http.Request) (*http.Response, error)) *wireSeam {
	t.Helper()
	w := &wireSeam{}
	w.Sidecar = &Sidecar{
		baseURL: "http://sidecar.invalid",
		client: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			raw, err := io.ReadAll(r.Body)
			if err != nil {
				t.Errorf("read request body: %v", err)
			}
			var body map[string]any
			if err := json.Unmarshal(raw, &body); err != nil {
				t.Errorf("request body is not a JSON object: %v", err)
			}
			w.mu.Lock()
			w.sent = append(w.sent, sentRequest{r.Method, r.URL.Path, r.Header.Get("Content-Type"), body})
			w.mu.Unlock()
			return reply(r)
		})},
	}
	return w
}

// respond builds a response with a status and a body whose Close succeeds.
func respond(status int, body string) func(*http.Request) (*http.Response, error) {
	return func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}, nil
	}
}
