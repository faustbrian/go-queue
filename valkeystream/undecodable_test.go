package valkeystream

import (
	"bytes"
	"errors"
	"testing"
	"time"

	"github.com/faustbrian/go-queue/v2/internal/streamqueue"
	"github.com/faustbrian/go-queue/v2/job"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Each entry the Worker cannot decode is observed once, after dead-lettering,
// with its code, broker attempt and whether it reached the dead-letter stream;
// decodable entries and a panicking observer do not disturb delivery.
func TestUndecodableObserverSeesEachUndecodableEntryOnce(t *testing.T) {
	t.Parallel()

	var observed []UndecodableDelivery
	transport := &recordTransportStub{}
	opts := options{commandTimeout: time.Second}
	require.NoError(t, WithUndecodableObserver(func(delivery UndecodableDelivery) {
		observed = append(observed, delivery)
	})(&opts))
	worker := &Worker{opts: opts, transport: transport}

	_, err := worker.decode(streamqueue.Delivery{ID: "1-0", Body: []byte("not-json"), Attempts: 2})
	require.Error(t, err)
	oversized := bytes.Repeat([]byte("a"), job.DefaultMaxMessageBytes+1)
	_, err = worker.decode(streamqueue.Delivery{ID: "2-0", Body: oversized, Attempts: 1})
	require.ErrorIs(t, err, job.ErrMessageTooLarge)
	transport.deadLetterErr = errors.New("dead letter failed")
	_, err = worker.decode(streamqueue.Delivery{ID: "3-0", Body: []byte("not-json"), Attempts: 1})
	require.ErrorIs(t, err, transport.deadLetterErr)
	message := job.NewMessage(rawMessage("payload"))
	_, err = worker.decode(streamqueue.Delivery{ID: "4-0", Body: message.Bytes(), Attempts: 1})
	require.NoError(t, err)

	require.Len(t, observed, 3)
	assert.Equal(t, "1-0", observed[0].ID)
	assert.Equal(t, "malformed_delivery", observed[0].Code)
	assert.Equal(t, int64(2), observed[0].Attempts)
	assert.True(t, observed[0].DeadLettered)
	assert.Error(t, observed[0].Err)
	assert.Equal(t, "message_too_large", observed[1].Code)
	assert.ErrorIs(t, observed[1].Err, job.ErrMessageTooLarge)
	assert.True(t, observed[1].DeadLettered)
	assert.Equal(t, int64(1), observed[1].Attempts)
	assert.Equal(t, "3-0", observed[2].ID)
	assert.False(t, observed[2].DeadLettered)
	assert.ErrorIs(t, observed[2].Err, transport.deadLetterErr)

	// The entry whose dead-lettering failed stayed pending; its redelivery is
	// observed again, settled this time.
	transport.deadLetterErr = nil
	_, err = worker.decode(streamqueue.Delivery{ID: "3-0", Body: []byte("not-json"), Attempts: 2})
	require.Error(t, err)
	require.Len(t, observed, 4)
	assert.Equal(t, UndecodableDelivery{ID: "3-0", Code: "malformed_delivery", Attempts: 2, DeadLettered: true, Err: observed[3].Err}, observed[3])

	logger := &countingLogger{}
	panicking := options{commandTimeout: time.Second, logger: logger}
	require.NoError(t, WithUndecodableObserver(func(UndecodableDelivery) { panic("observer") })(&panicking))
	_, err = (&Worker{opts: panicking, transport: &recordTransportStub{}}).decode(
		streamqueue.Delivery{ID: "5-0", Body: []byte("not-json"), Attempts: 1},
	)
	require.Error(t, err)
	assert.Equal(t, int64(1), int64(logger.errors.Load()))

	require.Error(t, WithUndecodableObserver(nil)(&options{}))
}
