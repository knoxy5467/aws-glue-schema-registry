package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	gluetypes "github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/segmentio/kafka-go"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/GolangDemoGSRKafka/pkg/config"
	pb "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/GolangDemoGSRKafka/pkg/proto"
	gsrcore "github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/core"
	"github.com/awslabs/aws-glue-schema-registry/multilang-schema-registry/golang/pkg/gsrserde-go/deserializer"
)

// logTo sends the standard logger to a buffer for the rest of the test.
func logTo(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	return &buf
}

// setRetryDelay sets the back-off after a read error for the rest of the
// test. The tests that call it never run in parallel.
func setRetryDelay(t *testing.T, d time.Duration) {
	t.Helper()
	old := retryDelay
	retryDelay = d
	t.Cleanup(func() { retryDelay = old })
}

// readStep is one result of ReadMessage: an error, or a message value.
type readStep struct {
	value string
	err   error
}

func (s readStep) label() string {
	if s.err != nil {
		return "err:" + s.err.Error()
	}
	return "msg:" + s.value
}

// idleCall is the label of a read that finds the script empty and blocks.
const idleCall = "blocked"

// barrier ends a scenario once every reader is idle. The last reader that
// blocks cancels the context. Each worker has then made the reads of its
// script and one idle read. It makes no read after the cancel.
type barrier struct {
	mu      sync.Mutex
	pending int
	cancel  context.CancelFunc
}

func (b *barrier) idle() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.pending--; b.pending == 0 {
		b.cancel()
	}
}

// scriptedReader serves its steps in order. When the script is empty, a read
// reports to the barrier and blocks until the context ends, as a reader on an
// idle topic does. It records every call to ReadMessage, including the calls
// after the script, with what each call did.
type scriptedReader struct {
	mu       sync.Mutex
	steps    []readStep
	calls    []string
	barrier  *barrier
	closeErr error
	closes   atomic.Int32
}

func (r *scriptedReader) ReadMessage(ctx context.Context) (kafka.Message, error) {
	r.mu.Lock()
	if len(r.steps) > 0 {
		s := r.steps[0]
		r.steps = r.steps[1:]
		r.calls = append(r.calls, s.label())
		r.mu.Unlock()
		if s.err != nil {
			return kafka.Message{}, s.err
		}
		return kafka.Message{Value: []byte(s.value)}, nil
	}
	r.calls = append(r.calls, idleCall)
	r.mu.Unlock()
	r.barrier.idle()
	<-ctx.Done()
	return kafka.Message{}, ctx.Err()
}

func (r *scriptedReader) Close() error {
	r.closes.Add(1)
	return r.closeErr
}

// topicScript is the script of one worker.
type topicScript struct {
	topic    string
	steps    []readStep
	closeErr error
}

// scenario is one row of the worker table.
type scenario struct {
	name    string
	scripts []topicScript
	// handlerErr is what every handler returns.
	handlerErr error
	// preCancel starts the workers with a context that has ended.
	preCancel bool
	// retryDelay is the back-off after a read error.
	retryDelay time.Duration
	// minElapsed is the least time that the row takes.
	minElapsed time.Duration
}

// runScenario runs one worker per script and checks what each worker did. A
// scenario ends when every reader is idle, and the context was cancelled
// before the start when the row says so.
func runScenario(t *testing.T, sc scenario) {
	t.Helper()
	logTo(t)
	setRetryDelay(t, sc.retryDelay)

	readers := make(map[string]*scriptedReader)
	want := make(map[string][]string)
	wantCalls := make(map[string][]string)

	// The timeout only keeps a hung row from hanging the run. A row that
	// reaches it fails on its call sequence.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	gate := &barrier{pending: len(sc.scripts), cancel: cancel}
	for _, s := range sc.scripts {
		readers[s.topic] = &scriptedReader{steps: append([]readStep(nil), s.steps...), barrier: gate, closeErr: s.closeErr}
		if sc.preCancel {
			continue
		}
		for _, step := range s.steps {
			wantCalls[s.topic] = append(wantCalls[s.topic], step.label())
			if step.err == nil {
				want[s.topic] = append(want[s.topic], step.value)
			}
		}
		wantCalls[s.topic] = append(wantCalls[s.topic], idleCall)
	}
	if sc.preCancel {
		cancel()
	}
	var mu sync.Mutex
	got := make(map[string][]string)
	handlerFor := func(topic string) messageHandler {
		return func(m kafka.Message) error {
			mu.Lock()
			defer mu.Unlock()
			got[topic] = append(got[topic], string(m.Value))
			return sc.handlerErr
		}
	}
	workers := make([]worker, 0, len(sc.scripts))
	for _, s := range sc.scripts {
		workers = append(workers, worker{topic: s.topic, reader: readers[s.topic], handle: handlerFor(s.topic)})
	}

	start := time.Now()
	err := runWorkers(ctx, cancel, workers)
	elapsed := time.Since(start)

	if elapsed < sc.minElapsed {
		t.Errorf("%s: finished after %v, want at least the back-off %v", sc.name, elapsed, sc.minElapsed)
	}
	closeFails := false
	for _, s := range sc.scripts {
		r := readers[s.topic]
		if !reflect.DeepEqual(got[s.topic], want[s.topic]) {
			t.Errorf("%s: topic %s handled %v, want %v", sc.name, s.topic, got[s.topic], want[s.topic])
		}
		if !reflect.DeepEqual(r.calls, wantCalls[s.topic]) {
			t.Errorf("%s: topic %s ReadMessage calls = %v, want %v", sc.name, s.topic, r.calls, wantCalls[s.topic])
		}
		if n := r.closes.Load(); n != 1 {
			t.Errorf("%s: topic %s reader closed %d times, want 1", sc.name, s.topic, n)
		}
		closeFails = closeFails || s.closeErr != nil
	}
	if !closeFails && err != nil {
		t.Errorf("%s: runWorkers() = %v, want nil", sc.name, err)
	}
	for _, s := range sc.scripts {
		mentioned := err != nil && strings.Contains(err.Error(), "close reader for topic "+s.topic+":")
		if s.closeErr == nil && mentioned {
			t.Errorf("%s: runWorkers() = %v, names topic %s that closed cleanly", sc.name, err, s.topic)
		}
		if s.closeErr != nil && !errors.Is(err, s.closeErr) {
			t.Errorf("%s: runWorkers() = %v, want it to carry %v", sc.name, err, s.closeErr)
		}
		if s.closeErr != nil && !mentioned {
			t.Errorf("%s: runWorkers() = %v, want it to name topic %s", sc.name, err, s.topic)
		}
	}
}

// workerRows builds the rows of the worker table. The first three keep the
// scenarios of the old tests. The rest is the product of the worker count,
// the first read, the handler result and the close result.
func workerRows() []scenario {
	closeErr := errors.New("close failed")
	rows := []scenario{
		{name: "two-topics-2-and-1-messages", scripts: []topicScript{
			{topic: "events-a", steps: []readStep{{value: "u1"}, {value: "u2"}}},
			{topic: "events-b", steps: []readStep{{value: "o1"}}},
		}},
		{name: "cancelled-context-close-error", preCancel: true, scripts: []topicScript{
			{topic: "t", steps: []readStep{{value: "never-read"}}, closeErr: closeErr},
		}},
		{name: "handler-errors-keep-the-worker-going", handlerErr: errors.New("bad message"), scripts: []topicScript{
			{topic: "t", steps: []readStep{{value: "a"}, {value: "b"}}},
		}},
		{name: "read-error-waits-the-retry-delay", retryDelay: 20 * time.Millisecond, minElapsed: 20 * time.Millisecond,
			scripts: []topicScript{{topic: "t", steps: []readStep{{err: errors.New("broker down")}, {value: "a"}}}}},
	}

	// A timeout must not wait. An hour of back-off would hang the row.
	pres := []struct {
		name  string
		step  *readStep
		delay time.Duration
	}{
		{"none", nil, time.Hour},
		{"deadline", &readStep{err: context.DeadlineExceeded}, time.Hour},
		{"other-error", &readStep{err: errors.New("broker down")}, 0},
	}
	handlerErrs := []struct {
		name string
		err  error
	}{{"ok", nil}, {"error", errors.New("bad message")}}
	for _, workers := range []int{1, 2} {
		for _, pre := range pres {
			for _, h := range handlerErrs {
				for _, closeFails := range []bool{false, true} {
					sc := scenario{retryDelay: pre.delay, handlerErr: h.err}
					closeName := "nil"
					if closeFails {
						closeName = "error"
					}
					sc.name = fmt.Sprintf("workers=%d/pre=%s/handler=%s/close=%s", workers, pre.name, h.name, closeName)
					for i := 1; i <= workers; i++ {
						topic := fmt.Sprintf("t%d", i)
						s := topicScript{topic: topic, steps: []readStep{{value: "msg-" + topic}}}
						if pre.step != nil {
							s.steps = append([]readStep{*pre.step}, s.steps...)
						}
						if closeFails {
							s.closeErr = fmt.Errorf("close %s", topic)
						}
						sc.scripts = append(sc.scripts, s)
					}
					rows = append(rows, sc)
				}
			}
		}
	}
	return rows
}

func TestRunWorkers_Grid(t *testing.T) {
	for _, sc := range workerRows() {
		t.Run(sc.name, func(t *testing.T) { runScenario(t, sc) })
	}
}

// A GSR frame is the version byte 3, the compression byte 0, the 16 bytes of
// the schema version id and the body. The body of a protobuf message starts
// with the index of the message in its schema.
var versionID = [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}

func frame(index byte, message proto.Message) []byte {
	body, err := proto.Marshal(message)
	if err != nil {
		panic(err)
	}
	out := append([]byte{3, 0}, versionID[:]...)
	return append(append(out, index), body...)
}

// glueStub serves one schema version and counts the calls. Any other method
// of the client panics.
type glueStub struct {
	gsrcore.GlueClient
	definition string
	err        error
	calls      atomic.Int32
}

func (g *glueStub) GetSchemaVersion(_ context.Context, in *glue.GetSchemaVersionInput, _ ...func(*glue.Options)) (*glue.GetSchemaVersionOutput, error) {
	g.calls.Add(1)
	if g.err != nil {
		return nil, g.err
	}
	return &glue.GetSchemaVersionOutput{
		SchemaVersionId:  in.SchemaVersionId,
		SchemaDefinition: aws.String(g.definition),
		DataFormat:       gluetypes.DataFormatProtobuf,
	}, nil
}

// messageKind holds what differs between the user and the order processors.
type messageKind struct {
	noun string
	// protoFile is the schema file under protos.
	protoFile  string
	descriptor protoreflect.MessageDescriptor
	// index is the position of the message in its schema.
	index   byte
	process func(kafka.Message, *deserializer.Deserializer) error
	message proto.Message
	// printed lists the lines that the processor logs for message.
	printed []string
}

func messageKinds() []messageKind {
	return []messageKind{
		{
			noun:       "user",
			protoFile:  "user.proto",
			descriptor: (&pb.User{}).ProtoReflect().Descriptor(),
			index:      1, // demo.Address sorts before demo.User
			process:    processUserMessage,
			message: &pb.User{
				Id: 7, Name: "Ada Lovelace", Email: "ada@example.com", Age: 36,
				Hobbies: []string{"math", "chess"},
				Address: &pb.Address{Street: "1 Main St", City: "London", State: "LN", ZipCode: "N1", Country: "UK"},
			},
			printed: []string{"ID: 7", "Name: Ada Lovelace", "Email: ada@example.com", "Age: 36",
				"Hobbies: [math chess]", "Address: 1 Main St, London, LN N1, UK"},
		},
		{
			noun:       "order",
			protoFile:  "order.proto",
			descriptor: (&pb.Order{}).ProtoReflect().Descriptor(),
			index:      0,
			process:    processOrderMessage,
			message: &pb.Order{
				Id: 11, UserId: 7, TotalAmount: 24.5, Status: pb.OrderStatus_SHIPPED,
				CreatedAt: timestamppb.New(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)),
				Items:     []*pb.OrderItem{{ProductId: 3, ProductName: "pen", Quantity: 2, UnitPrice: 12.25}},
			},
			printed: []string{"ID: 11", "User ID: 7", "Total Amount: $24.50", "Status: SHIPPED",
				"Created At: 2026-01-02T03:04:05Z", "Items (1):", "pen (ID: 3): 2 x $12.25 = $24.50"},
		},
	}
}

// newDeserializer builds a deserializer for the kind over a stub Glue client.
func newDeserializer(t *testing.T, k messageKind, glueErr error) (*deserializer.Deserializer, *glueStub) {
	t.Helper()
	text, err := os.ReadFile("../../protos/" + k.protoFile)
	if err != nil {
		t.Fatal(err)
	}
	stub := &glueStub{definition: string(text), err: glueErr}
	dec, err := gsrcore.NewGsrDecoderForTest(stub, gsrcore.GsrDecoderOptions{RegistryName: "default-registry"})
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.ProtobufConfiguration(map[string]string{"region": "us-east-1"}, k.descriptor)
	d, err := deserializer.NewDeserializerWithDecoder(cfg, dec)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	return d, stub
}

// inputRow is one input of the processor table.
type inputRow struct {
	name    string
	glueErr error
	closed  bool
	frame   func(messageKind) []byte
	// wantErr is a format for the start of the error text. It is empty for success.
	wantErr   string
	wantChain error
	wantCalls int32
}

func TestProcessMessage_Grid(t *testing.T) {
	notFound := errors.New("schema version not found")
	validFrame := func(k messageKind) []byte { return frame(k.index, k.message) }
	inputs := []inputRow{
		{name: "non-gsr-bytes", wantErr: "%s message cannot be deserialized",
			frame: func(messageKind) []byte { return []byte("this is not a GSR frame") }},
		{name: "unknown-version", glueErr: notFound, wantErr: "failed to deserialize %s message",
			wantChain: notFound, wantCalls: 1, frame: validFrame},
		{name: "valid-frame", wantCalls: 1, frame: validFrame},
		{name: "closed-deserializer", closed: true, wantErr: "failed to deserialize %s message",
			wantChain: deserializer.ErrClosed, frame: validFrame},
	}
	for _, k := range messageKinds() {
		for _, in := range inputs {
			t.Run(k.noun+"/"+in.name, func(t *testing.T) { checkProcess(t, k, in) })
		}
	}
}

func checkProcess(t *testing.T, k messageKind, in inputRow) {
	t.Helper()
	name := k.noun + "/" + in.name
	out := logTo(t)
	d, stub := newDeserializer(t, k, in.glueErr)
	if in.closed {
		if err := d.Close(); err != nil {
			t.Fatalf("%s: Close() = %v", name, err)
		}
	}

	err := k.process(kafka.Message{Topic: "events", Value: in.frame(k)}, d)

	if in.wantErr == "" {
		if err != nil {
			t.Fatalf("%s: process() = %v, want nil", name, err)
		}
		for _, line := range k.printed {
			if !strings.Contains(out.String(), line) {
				t.Errorf("%s: log lacks %q:\n%s", name, line, out.String())
			}
		}
	} else {
		want := fmt.Sprintf(in.wantErr, k.noun)
		if err == nil || !strings.HasPrefix(err.Error(), want) {
			t.Errorf("%s: process() = %v, want an error that starts %q", name, err, want)
		}
		if in.wantChain != nil && !errors.Is(err, in.wantChain) {
			t.Errorf("%s: process() = %v, want it to wrap %v", name, err, in.wantChain)
		}
		if strings.Contains(out.String(), "MESSAGE ===") {
			t.Errorf("%s: a failed message was printed:\n%s", name, out.String())
		}
	}
	if n := stub.calls.Load(); n != in.wantCalls {
		t.Errorf("%s: Glue was called %d times, want %d", name, n, in.wantCalls)
	}
}
