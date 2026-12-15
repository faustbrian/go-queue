package jobenvelope

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEncodeDecodeRoundTrip(t *testing.T) {
	body, err := Encode("send-invoice", map[string]int{"amount": 7})
	require.NoError(t, err)
	assert.JSONEq(t, `{"v":1,"job":"send-invoice","payload":{"amount":7}}`, string(body))

	envelope, err := Decode(body)
	require.NoError(t, err)
	assert.Equal(t, "send-invoice", envelope.Job)
	var payload map[string]int
	require.NoError(t, DecodePayload(envelope.Payload, &payload))
	assert.Equal(t, map[string]int{"amount": 7}, payload)
}

func TestEncodeReportsAnUnsupportedPayload(t *testing.T) {
	_, err := Encode("channel", make(chan int))

	var unsupported *json.UnsupportedTypeError
	require.ErrorAs(t, err, &unsupported)
	assert.ErrorContains(t, err, `encode job "channel" payload`)
}

func TestDecodeRejectsBodiesThatAreNotEnvelopes(t *testing.T) {
	for name, body := range map[string]string{
		"not json":        "plain",
		"missing job":     `{"v":1,"payload":{}}`,
		"empty job":       `{"v":1,"job":"","payload":{}}`,
		"missing payload": `{"v":1,"job":"x"}`,
		"blank payload":   `{"v":1,"job":"x","payload":  }`,
		"wrong job type":  `{"v":1,"job":1,"payload":{}}`,
		"missing version": `{"job":"x","payload":{}}`,
		"unknown version": `{"v":2,"job":"x","payload":{}}`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Decode([]byte(body))

			assert.ErrorIs(t, err, ErrMalformed)
		})
	}
}

func TestDecodeAcceptsANullPayload(t *testing.T) {
	envelope, err := Decode([]byte(`{"v":1,"job":"x","payload":null}`))

	require.NoError(t, err)
	assert.Equal(t, json.RawMessage("null"), envelope.Payload)
}
