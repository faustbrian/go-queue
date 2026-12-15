package job

import "time"

// Options configures retry behavior and timeouts for individual jobs.
// These settings control how failed tasks are retried and when they time out.
type Options struct {
	retryCount  int64         // Maximum number of retry attempts (0 means no retries)
	retryDelay  time.Duration // Fixed delay between retries (0 uses exponential backoff)
	retryFactor float64       // Exponential backoff multiplier (default: 2)
	retryMin    time.Duration // Minimum backoff delay (default: 100ms)
	retryMax    time.Duration // Maximum backoff delay (default: 10s)
	jitter      bool          // Add randomization to backoff to prevent thundering herd (default: false)

	timeout  time.Duration // Maximum time allowed for job execution (default: 60 minutes)
	metadata *Metadata     // Optional bounded operational identity
}

// newDefaultOptions creates job options with sensible defaults:
//   - retryCount: 0 (no automatic retries)
//   - retryDelay: 0 (uses exponential backoff when retries are enabled)
//   - retryFactor: 2 (doubles the delay between each retry)
//   - retryMin: 100ms (minimum backoff delay)
//   - retryMax: 10s (maximum backoff delay)
//   - timeout: 60 minutes (job execution timeout)
//   - jitter: false (no randomization in backoff)
func newDefaultOptions() Options {
	return Options{
		retryCount:  0,
		retryDelay:  0,
		retryFactor: 2,
		retryMin:    100 * time.Millisecond,
		retryMax:    10 * time.Second,
		timeout:     60 * time.Minute,
		jitter:      false,
	}
}

// AllowOption provides optional configuration for individual job execution.
// All fields are pointers to distinguish between "not set" and "set to zero value".
// This allows partial configuration while keeping unspecified fields at their defaults.
//
// Build one with the value-typed methods instead of the pointer helpers:
//
//	opts := job.AllowOption{}.
//	    WithRetryCount(3).          // Retry failed jobs up to 3 times
//	    WithTimeout(5 * time.Minute) // 5 minute timeout
//	q.QueueTask(myTask, opts)
type AllowOption struct {
	// RetryCount is additional attempts; nil selects zero.
	RetryCount *int64 // Maximum retry attempts (nil uses default: 0)
	// RetryDelay is fixed delay; nil/zero selects exponential backoff.
	RetryDelay *time.Duration // Fixed delay between retries (nil uses exponential backoff)
	// RetryFactor is backoff multiplier; nil selects two.
	RetryFactor *float64 // Backoff multiplier (nil uses default: 2)
	// RetryMin is initial backoff duration; nil selects 100ms.
	RetryMin *time.Duration // Minimum backoff delay (nil uses default: 100ms)
	// RetryMax is backoff cap; nil selects 10s.
	RetryMax *time.Duration // Maximum backoff delay (nil uses default: 10s)
	// Jitter enables randomized backoff; nil selects false.
	Jitter *bool // Enable backoff jitter (nil uses default: false)
	// Timeout is the total cooperative execution budget; nil selects 60 minutes.
	Timeout *time.Duration // Job execution timeout (nil uses default: 60 minutes)
	// Metadata is cloned from the first option; nil means no operational identity.
	Metadata *Metadata // Optional bounded identity propagated to operational records
}

// WithRetryCount returns a copy of o with RetryCount set to count.
func (o AllowOption) WithRetryCount(count int64) AllowOption {
	o.RetryCount = &count
	return o
}

// WithRetryDelay returns a copy of o with a fixed delay between retries. A zero
// delay selects exponential backoff.
func (o AllowOption) WithRetryDelay(delay time.Duration) AllowOption {
	o.RetryDelay = &delay
	return o
}

// WithRetryFactor returns a copy of o with the backoff multiplier set to factor.
func (o AllowOption) WithRetryFactor(factor float64) AllowOption {
	o.RetryFactor = &factor
	return o
}

// WithRetryMin returns a copy of o with the initial backoff delay set to delay.
func (o AllowOption) WithRetryMin(delay time.Duration) AllowOption {
	o.RetryMin = &delay
	return o
}

// WithRetryMax returns a copy of o with the backoff cap set to delay.
func (o AllowOption) WithRetryMax(delay time.Duration) AllowOption {
	o.RetryMax = &delay
	return o
}

// WithJitter returns a copy of o with randomized backoff enabled or disabled.
func (o AllowOption) WithJitter(enabled bool) AllowOption {
	o.Jitter = &enabled
	return o
}

// WithTimeout returns a copy of o with the total execution budget set to timeout.
func (o AllowOption) WithTimeout(timeout time.Duration) AllowOption {
	o.Timeout = &timeout
	return o
}

// WithMetadata returns a copy of o carrying a copy of metadata. NewOptions
// clones it again, so later changes to metadata do not reach queued work.
func (o AllowOption) WithMetadata(metadata Metadata) AllowOption {
	o.Metadata = &metadata
	return o
}

// NewOptions overlays defaults with only the first AllowOption; later values
// are ignored. Pointer fields are read immediately, and metadata maps/time are
// cloned. Validation is deferred to Message.Validate or queue admission.
func NewOptions(opts ...AllowOption) Options {
	o := newDefaultOptions()

	if len(opts) != 0 {
		if opts[0].RetryCount != nil && *opts[0].RetryCount != o.retryCount {
			o.retryCount = *opts[0].RetryCount
		}

		if opts[0].RetryDelay != nil && *opts[0].RetryDelay != o.retryDelay {
			o.retryDelay = *opts[0].RetryDelay
		}

		if opts[0].Timeout != nil && *opts[0].Timeout != o.timeout {
			o.timeout = *opts[0].Timeout
		}

		if opts[0].RetryFactor != nil && *opts[0].RetryFactor != o.retryFactor {
			o.retryFactor = *opts[0].RetryFactor
		}

		if opts[0].RetryMin != nil && *opts[0].RetryMin != o.retryMin {
			o.retryMin = *opts[0].RetryMin
		}

		if opts[0].RetryMax != nil && *opts[0].RetryMax != o.retryMax {
			o.retryMax = *opts[0].RetryMax
		}

		if opts[0].Jitter != nil && *opts[0].Jitter != o.jitter {
			o.jitter = *opts[0].Jitter
		}

		o.metadata = cloneMetadata(opts[0].Metadata)
	}

	return o
}

// Int64 is a helper function that creates a pointer to an int64 value.
// Useful for setting AllowOption fields that require *int64.
//
// Example:
//
//	opts := AllowOption{RetryCount: job.Int64(3)}
//
// Deprecated: Use the AllowOption WithRetryCount method, which takes the value
// directly. Int64 remains for compatibility and is removed in v3.
func Int64(val int64) *int64 {
	return &val
}

// Float64 is a helper function that creates a pointer to a float64 value.
// Useful for setting AllowOption fields that require *float64.
//
// Example:
//
//	opts := AllowOption{RetryFactor: job.Float64(1.5)}
//
// Deprecated: Use the AllowOption WithRetryFactor method, which takes the value
// directly. Float64 remains for compatibility and is removed in v3.
func Float64(val float64) *float64 {
	return &val
}

// Time is a helper function that creates a pointer to a time.Duration value.
// Useful for setting AllowOption fields that require *time.Duration.
//
// Example:
//
//	opts := AllowOption{
//	    Timeout:    job.Time(5 * time.Minute),
//	    RetryDelay: job.Time(2 * time.Second),
//	}
//
// Deprecated: Use the AllowOption WithTimeout, WithRetryDelay, WithRetryMin
// or WithRetryMax method, which takes the value directly. Time remains for compatibility and is removed in v3.
func Time(v time.Duration) *time.Duration {
	return &v
}

// Bool is a helper function that creates a pointer to a bool value.
// Useful for setting AllowOption fields that require *bool.
//
// Example:
//
//	opts := AllowOption{Jitter: job.Bool(true)}
//
// Deprecated: Use the AllowOption WithJitter method, which takes the value
// directly. Bool remains for compatibility and is removed in v3.
func Bool(val bool) *bool {
	return &val
}
