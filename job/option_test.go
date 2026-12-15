package job

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// TestMessageEncodeDecode test message encode and decode
func TestOptions(t *testing.T) {
	o := NewOptions(
		AllowOption{
			RetryCount: Int64(100),
			RetryDelay: Time(30 * time.Millisecond),
			Timeout:    Time(3 * time.Millisecond),
			Jitter:     Bool(true),
		},
	)

	assert.Equal(t, int64(100), o.retryCount)
	assert.Equal(t, 30*time.Millisecond, o.retryDelay)
	assert.Equal(t, 3*time.Millisecond, o.timeout)
	assert.Equal(t, 100*time.Millisecond, o.retryMin)
	assert.Equal(t, 10*time.Second, o.retryMax)
	assert.Equal(t, 2.0, o.retryFactor)
	assert.True(t, o.jitter)
}

func TestAllowOptionBuildersSetEveryFieldWithoutSharingState(t *testing.T) {
	metadata := Metadata{JobType: "invoice"}
	base := AllowOption{}
	built := base.
		WithRetryCount(4).
		WithRetryDelay(2 * time.Second).
		WithRetryFactor(1.5).
		WithRetryMin(time.Second).
		WithRetryMax(time.Minute).
		WithJitter(true).
		WithTimeout(5 * time.Minute).
		WithMetadata(metadata)

	assert.Equal(t, AllowOption{}, base, "builders must not change the receiver")
	metadata.JobType = "changed after build"

	o := NewOptions(built)
	assert.Equal(t, int64(4), o.retryCount)
	assert.Equal(t, 2*time.Second, o.retryDelay)
	assert.Equal(t, 1.5, o.retryFactor)
	assert.Equal(t, time.Second, o.retryMin)
	assert.Equal(t, time.Minute, o.retryMax)
	assert.True(t, o.jitter)
	assert.Equal(t, 5*time.Minute, o.timeout)
	if assert.NotNil(t, o.metadata) {
		assert.Equal(t, "invoice", o.metadata.JobType)
	}
}

func TestAllowOptionBuildersMatchPointerHelpers(t *testing.T) {
	built := AllowOption{}.WithRetryCount(0).WithRetryDelay(0).WithJitter(false)
	// The deprecated pointer helpers are the compatibility oracle.
	literal := AllowOption{RetryCount: Int64(0), RetryDelay: Time(0), Jitter: Bool(false)}

	assert.Equal(t, literal, built)
	assert.Equal(t, NewOptions(literal), NewOptions(built))
}
