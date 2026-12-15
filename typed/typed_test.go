package typed_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	queue "github.com/faustbrian/go-queue/v2"
	"github.com/faustbrian/go-queue/v2/core"
	"github.com/faustbrian/go-queue/v2/job"
	"github.com/faustbrian/go-queue/v2/management"
	"github.com/faustbrian/go-queue/v2/typed"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type invoice struct {
	ID     string `json:"id"`
	Amount int    `json:"amount"`
}

var sendInvoice = typed.Define[invoice]("send-invoice")

type rawMessage []byte

func (m rawMessage) Bytes() []byte { return m }

func deliver(t *testing.T, body []byte) core.TaskMessage {
	t.Helper()
	message := job.NewMessage(rawMessage(body))
	return &message
}

func TestDispatchedJobReachesItsHandlerThroughARingQueue(t *testing.T) {
	registry := typed.NewRegistry()
	handled := make(chan invoice, 1)
	require.NoError(t, typed.Register(registry, sendInvoice, func(_ context.Context, value invoice) error {
		handled <- value
		return nil
	}))
	q, err := queue.NewQueue(queue.WithWorker(queue.NewRing(queue.WithFn(registry.Handle))))
	require.NoError(t, err)
	q.Start()
	t.Cleanup(q.Release)

	require.NoError(t, typed.Dispatch(t.Context(), q, sendInvoice, invoice{ID: "inv-1", Amount: 1250}))

	select {
	case got := <-handled:
		assert.Equal(t, invoice{ID: "inv-1", Amount: 1250}, got)
	case <-time.After(5 * time.Second):
		t.Fatal("typed job was not handled")
	}
}

type capturedPublish struct {
	body    []byte
	options []job.AllowOption
	at      time.Time
	ctx     context.Context
}

// capturingPublisher records calls; it implements Publisher only.
type capturingPublisher struct {
	calls []capturedPublish
	err   error
}

func (p *capturingPublisher) Queue(message core.QueuedMessage, opts ...job.AllowOption) error {
	p.calls = append(p.calls, capturedPublish{body: message.Bytes(), options: opts})
	return p.err
}

// capturingDelayedPublisher also implements DelayedPublisher.
type capturingDelayedPublisher struct {
	capturingPublisher
}

func (p *capturingDelayedPublisher) QueueAt(
	ctx context.Context, message core.QueuedMessage, at time.Time, opts ...job.AllowOption,
) error {
	p.calls = append(p.calls, capturedPublish{body: message.Bytes(), options: opts, at: at, ctx: ctx})
	return p.err
}

func TestDispatchEncodesTheEnvelopeAndNamesTheJob(t *testing.T) {
	publisher := &capturingPublisher{}

	require.NoError(t, typed.Dispatch(t.Context(), publisher, sendInvoice, invoice{ID: "inv-2", Amount: 7},
		typed.WithOptions(job.AllowOption{}.WithRetryCount(3))))

	require.Len(t, publisher.calls, 1)
	assert.JSONEq(t, `{"v":1,"job":"send-invoice","payload":{"id":"inv-2","amount":7}}`, string(publisher.calls[0].body))
	require.Len(t, publisher.calls[0].options, 1)
	options := publisher.calls[0].options[0]
	require.NotNil(t, options.RetryCount)
	assert.Equal(t, int64(3), *options.RetryCount)
	require.NotNil(t, options.Metadata)
	assert.Equal(t, "send-invoice", options.Metadata.JobType)
}

func TestDispatchKeepsACallerJobTypeAndDoesNotMutateTheCallerMetadata(t *testing.T) {
	publisher := &capturingPublisher{}
	metadata := &job.Metadata{JobType: "billing.invoice", TenantID: "tenant-1"}

	require.NoError(t, typed.Dispatch(t.Context(), publisher, sendInvoice, invoice{},
		typed.WithOptions(job.AllowOption{Metadata: metadata})))
	require.NoError(t, typed.Dispatch(t.Context(), publisher, sendInvoice, invoice{},
		typed.WithOptions(job.AllowOption{Metadata: &job.Metadata{TenantID: "tenant-2"}})))

	require.Len(t, publisher.calls, 2)
	assert.Equal(t, "billing.invoice", publisher.calls[0].options[0].Metadata.JobType)
	assert.Equal(t, "tenant-1", publisher.calls[0].options[0].Metadata.TenantID)
	assert.Equal(t, "send-invoice", publisher.calls[1].options[0].Metadata.JobType)
	assert.Equal(t, "tenant-2", publisher.calls[1].options[0].Metadata.TenantID)
	assert.Equal(t, job.Metadata{JobType: "billing.invoice", TenantID: "tenant-1"}, *metadata)
}

func TestDispatchDelaysThroughADelayedPublisher(t *testing.T) {
	at := time.Date(2031, time.February, 3, 4, 5, 6, 0, time.UTC)

	for name, test := range map[string]struct {
		options []typed.DispatchOption
		wantAt  func(before, after time.Time) (time.Time, time.Time)
	}{
		"delay until": {
			options: []typed.DispatchOption{typed.DelayUntil(at)},
			wantAt:  func(time.Time, time.Time) (time.Time, time.Time) { return at, at },
		},
		"relative delay": {
			options: []typed.DispatchOption{typed.WithDelay(time.Hour)},
			wantAt: func(before, after time.Time) (time.Time, time.Time) {
				return before.Add(time.Hour), after.Add(time.Hour)
			},
		},
		"past due time": {
			options: []typed.DispatchOption{typed.DelayUntil(at.AddDate(-20, 0, 0))},
			wantAt: func(time.Time, time.Time) (time.Time, time.Time) {
				return at.AddDate(-20, 0, 0), at.AddDate(-20, 0, 0)
			},
		},
		"zero delay is immediate":     {options: []typed.DispatchOption{typed.WithDelay(0)}},
		"negative delay is immediate": {options: []typed.DispatchOption{typed.WithDelay(-time.Second)}},
		"later option wins":           {options: []typed.DispatchOption{typed.DelayUntil(at), typed.WithDelay(0)}},
		"nil option is ignored":       {options: []typed.DispatchOption{nil}},
	} {
		t.Run(name, func(t *testing.T) {
			publisher := &capturingDelayedPublisher{}
			before := time.Now()

			require.NoError(t, typed.Dispatch(t.Context(), publisher, sendInvoice, invoice{ID: "x"}, test.options...))

			after := time.Now()
			require.Len(t, publisher.calls, 1)
			call := publisher.calls[0]
			if test.wantAt == nil {
				assert.True(t, call.at.IsZero(), "an immediate dispatch must use Queue")
				assert.Nil(t, call.ctx, "an immediate dispatch must use Queue")
				return
			}
			earliest, latest := test.wantAt(before, after)
			assert.False(t, call.at.Before(earliest))
			assert.False(t, call.at.After(latest))
			assert.NotNil(t, call.ctx)
		})
	}
}

func TestDispatchRejectsWhatItCannotAdmit(t *testing.T) {
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	publisherErr := errors.New("broker unavailable")

	for name, test := range map[string]struct {
		ctx       context.Context
		publisher typed.Publisher
		job       typed.Job[invoice]
		options   []typed.DispatchOption
		want      error
	}{
		"nil context":      {publisher: &capturingPublisher{}, job: sendInvoice, want: context.Canceled},
		"canceled context": {ctx: canceled, publisher: &capturingPublisher{}, job: sendInvoice, want: context.Canceled},
		"nil publisher":    {ctx: context.Background(), job: sendInvoice, want: typed.ErrInvalidJob},
		"blank job name":   {ctx: context.Background(), publisher: &capturingPublisher{}, job: typed.Define[invoice](" "), want: typed.ErrInvalidJob},
		"oversized job name": {
			ctx: context.Background(), publisher: &capturingPublisher{},
			job: typed.Define[invoice](strings.Repeat("j", job.MaxMetadataValueBytes+1)), want: typed.ErrInvalidJob,
		},
		"delay without delayed publisher": {
			ctx: context.Background(), publisher: &capturingPublisher{}, job: sendInvoice,
			options: []typed.DispatchOption{typed.WithDelay(time.Minute)}, want: queue.ErrUnsupported,
		},
		"zero due time": {
			ctx: context.Background(), publisher: &capturingDelayedPublisher{}, job: sendInvoice,
			options: []typed.DispatchOption{typed.DelayUntil(time.Time{})}, want: queue.ErrInvalidDueTime,
		},
		"publisher failure": {
			ctx: context.Background(), publisher: &capturingPublisher{err: publisherErr}, job: sendInvoice,
			want: publisherErr,
		},
	} {
		t.Run(name, func(t *testing.T) {
			err := typed.Dispatch(test.ctx, test.publisher, test.job, invoice{ID: "x"}, test.options...)

			require.ErrorIs(t, err, test.want)
			if name == "publisher failure" {
				return
			}
			switch publisher := test.publisher.(type) {
			case *capturingPublisher:
				assert.Empty(t, publisher.calls)
			case *capturingDelayedPublisher:
				assert.Empty(t, publisher.calls)
			}
		})
	}
}

func TestDispatchThroughAQueueWithoutDelayStoreIsUnsupported(t *testing.T) {
	q, err := queue.NewQueue(queue.WithWorker(queue.NewRing()))
	require.NoError(t, err)

	err = typed.Dispatch(t.Context(), q, sendInvoice, invoice{}, typed.WithDelay(time.Minute))

	require.ErrorIs(t, err, queue.ErrUnsupported)
	assert.ErrorIs(t, err, errors.ErrUnsupported)
	assert.Zero(t, q.SubmittedTasks())
}

func TestDispatchReportsAnUnencodablePayload(t *testing.T) {
	publisher := &capturingPublisher{}
	channelJob := typed.Define[chan int]("channel")

	err := typed.Dispatch(t.Context(), publisher, channelJob, make(chan int))

	var unsupported *json.UnsupportedTypeError
	require.ErrorAs(t, err, &unsupported)
	assert.Empty(t, publisher.calls)
}

func TestRegisterRejectsInvalidAndDuplicateHandlers(t *testing.T) {
	handle := func(context.Context, invoice) error { return nil }
	registry := typed.NewRegistry()
	require.NoError(t, typed.Register(registry, sendInvoice, handle))

	assert.ErrorIs(t, typed.Register(registry, sendInvoice, handle), typed.ErrDuplicateJob)
	assert.ErrorIs(t, typed.Register(registry, typed.Define[invoice]("other"), nil), typed.ErrInvalidJob)
	assert.ErrorIs(t, typed.Register(registry, typed.Define[invoice](""), handle), typed.ErrInvalidJob)
	assert.ErrorIs(t, typed.Register(nil, sendInvoice, handle), typed.ErrInvalidJob)
	assert.ErrorIs(t, typed.Register(registry, typed.Define[string]("send-invoice"), func(context.Context, string) error {
		return nil
	}), typed.ErrDuplicateJob, "a name is registered once, whatever its payload type")
}

func TestZeroValueRegistryAcceptsRegistrations(t *testing.T) {
	var registry typed.Registry
	called := false
	require.NoError(t, typed.Register(&registry, sendInvoice, func(context.Context, invoice) error {
		called = true
		return nil
	}))

	require.NoError(t, registry.Handle(t.Context(), deliver(t, []byte(`{"v":1,"job":"send-invoice","payload":{}}`))))
	assert.True(t, called)
}

func TestHandleClassifiesDeliveriesItCannotRoute(t *testing.T) {
	registry := typed.NewRegistry()
	require.NoError(t, typed.Register(registry, sendInvoice, func(context.Context, invoice) error {
		t.Error("handler must not run for an undecodable delivery")
		return nil
	}))

	for name, test := range map[string]struct {
		task     core.TaskMessage
		wantCode string
		wantErr  error
	}{
		"unknown job": {
			task:     deliver(t, []byte(`{"v":1,"job":"refund","payload":{}}`)),
			wantCode: typed.FailureCodeUnknownJob, wantErr: typed.ErrUnknownJob,
		},
		"not json": {
			task:     deliver(t, []byte("plain bytes")),
			wantCode: typed.FailureCodeMalformedJob, wantErr: typed.ErrMalformedJob,
		},
		"unknown envelope version": {
			task:     deliver(t, []byte(`{"v":2,"job":"send-invoice","payload":{}}`)),
			wantCode: typed.FailureCodeMalformedJob, wantErr: typed.ErrMalformedJob,
		},
		"missing job name": {
			task:     deliver(t, []byte(`{"v":1,"payload":{}}`)),
			wantCode: typed.FailureCodeMalformedJob, wantErr: typed.ErrMalformedJob,
		},
		"missing payload": {
			task:     deliver(t, []byte(`{"v":1,"job":"send-invoice"}`)),
			wantCode: typed.FailureCodeMalformedJob, wantErr: typed.ErrMalformedJob,
		},
		"payload of the wrong type": {
			task:     deliver(t, []byte(`{"v":1,"job":"send-invoice","payload":{"amount":"twelve"}}`)),
			wantCode: typed.FailureCodeMalformedJob, wantErr: typed.ErrMalformedJob,
		},
		"nil delivery": {
			wantCode: typed.FailureCodeMalformedJob, wantErr: typed.ErrMalformedJob,
		},
	} {
		t.Run(name, func(t *testing.T) {
			err := registry.Handle(t.Context(), test.task)

			require.ErrorIs(t, err, test.wantErr)
			resolution := management.ResolveFailure(err)
			assert.Equal(t, management.ClassificationMalformed, resolution.Classification)
			assert.Equal(t, test.wantCode, resolution.Code)
		})
	}
}

func TestHandleReturnsHandlerErrorsUnchanged(t *testing.T) {
	retryable := errors.New("mail server busy")
	permanent := management.NewFailure(management.ClassificationPermanent, "invalid_address", errors.New("bad"))
	var next error
	registry := typed.NewRegistry()
	require.NoError(t, typed.Register(registry, sendInvoice, func(context.Context, invoice) error { return next }))
	task := deliver(t, []byte(`{"v":1,"job":"send-invoice","payload":{"id":"inv-3"}}`))

	for _, want := range []error{retryable, permanent} {
		next = want
		err := registry.Handle(t.Context(), task)
		assert.Same(t, want, err)
	}
	assert.Equal(t, management.ClassificationRetryable, management.ClassifyFailure(retryable))
}

func TestHandlerReceivesTheDeliveryContext(t *testing.T) {
	type key struct{}
	registry := typed.NewRegistry()
	var got any
	require.NoError(t, typed.Register(registry, sendInvoice, func(ctx context.Context, _ invoice) error {
		got = ctx.Value(key{})
		return nil
	}))

	ctx := context.WithValue(t.Context(), key{}, "delivery")
	require.NoError(t, registry.Handle(ctx, deliver(t, []byte(`{"v":1,"job":"send-invoice","payload":{}}`))))
	assert.Equal(t, "delivery", got)
}

func TestJobNameIsTheWireName(t *testing.T) {
	assert.Equal(t, "send-invoice", sendInvoice.Name())
}

// TestWrongPayloadTypeDoesNotCompile builds programs that pass the wrong
// payload type to Dispatch and Register and requires the compiler to reject
// each of them.
func TestWrongPayloadTypeDoesNotCompile(t *testing.T) {
	// go test puts its own toolchain first on PATH.
	goTool, err := exec.LookPath("go")
	require.NoError(t, err, "the go tool is required to prove the compile-time contract")
	for name, test := range map[string]struct {
		body string
		want string
	}{
		"dispatch": {
			body: `typed.Dispatch(context.Background(), publisher, sendInvoice, "not an invoice")`,
			want: `cannot use "not an invoice"`,
		},
		"register": {
			body: `typed.Register(typed.NewRegistry(), sendInvoice, func(context.Context, string) error { return nil })`,
			want: "does not match inferred type func(context.Context, invoice) error",
		},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			source := `package main

import (
	"context"

	"github.com/faustbrian/go-queue/v2/typed"
)

type invoice struct{ ID string }

var sendInvoice = typed.Define[invoice]("send-invoice")

var publisher typed.Publisher

func main() {
	_ = ` + test.body + `
}
`
			writeConsumerModule(t, dir, source)
			command := exec.CommandContext(t.Context(), goTool, "build", "-o", os.DevNull, ".")
			command.Dir = dir
			command.Env = append(os.Environ(), "GOFLAGS=-mod=mod", "GOWORK=off")
			output, err := command.CombinedOutput()

			require.Error(t, err, "a wrong payload type compiled:\n%s", output)
			assert.Contains(t, string(output), test.want)
			assert.Contains(t, string(output), "main.go")
		})
	}
}

// writeConsumerModule writes source as a consumer module that uses this
// checkout of go-queue, with its dependency checksums.
func writeConsumerModule(t *testing.T, dir, source string) {
	t.Helper()
	root, err := filepath.Abs("..")
	require.NoError(t, err)
	rootModule, err := os.ReadFile(filepath.Join(root, "go.mod"))
	require.NoError(t, err)
	var directives []string
	for _, line := range strings.Split(string(rootModule), "\n") {
		if strings.HasPrefix(line, "go ") || strings.HasPrefix(line, "toolchain ") {
			directives = append(directives, line)
		}
	}
	module := "module example.com/consumer\n\n" + strings.Join(directives, "\n") +
		"\n\nrequire github.com/faustbrian/go-queue/v2 v2.0.0\n\n" +
		"replace github.com/faustbrian/go-queue/v2 => " + root + "\n"
	sums, err := os.ReadFile(filepath.Join(root, "go.sum"))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "go.mod"), []byte(module), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "go.sum"), sums, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "main.go"), []byte(source), 0o600))
}
