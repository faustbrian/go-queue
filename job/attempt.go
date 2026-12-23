package job

import "context"

// Attempt identifies one handler execution of a message.
type Attempt struct {
	// Delivery is the backend's 1-based delivery count, separate from local
	// handler retries, or zero when the backend does not track redelivery.
	Delivery int64
	// Handler counts handler executions within this delivery from one; it
	// grows with each local retry that RetryCount allows.
	Handler int64
}

type attemptContextKey struct{}

// ContextWithAttempt returns a child of ctx carrying attempt. The Queue sets
// it on every handler context; custom runners and tests may set it too.
func ContextWithAttempt(ctx context.Context, attempt Attempt) context.Context {
	return context.WithValue(ctx, attemptContextKey{}, attempt)
}

// AttemptFromContext returns the attempt of the handler execution ctx belongs
// to, and false when ctx carries none.
func AttemptFromContext(ctx context.Context) (Attempt, bool) {
	attempt, ok := ctx.Value(attemptContextKey{}).(Attempt)
	return attempt, ok
}
