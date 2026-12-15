// Package jobenvelope encodes the JSON wire envelope of typed jobs: the job
// name and its JSON payload. It is shared by package typed and queuetest so
// the recorder decodes exactly what a worker would.
package jobenvelope

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
)

// Version is the envelope format version Encode writes and Decode accepts.
const Version = 1

// ErrMalformed reports a body that is not a typed job envelope.
var ErrMalformed = errors.New("jobenvelope: malformed envelope")

// Envelope is the decoded wire form of one typed job.
type Envelope struct {
	// V is the envelope format version.
	V int `json:"v"`
	// Job is the registered job name.
	Job string `json:"job"`
	// Payload is the job value encoded as JSON.
	Payload json.RawMessage `json:"payload"`
}

// Encode marshals payload and wraps it with name.
func Encode(name string, payload any) ([]byte, error) {
	encoded, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("encode job %q payload: %w", name, err)
	}
	return json.Marshal(Envelope{V: Version, Job: name, Payload: encoded})
}

// Decode parses body and requires the current version, a job name and a
// payload. A missing or unknown version is malformed.
func Decode(body []byte) (Envelope, error) {
	var envelope Envelope
	if err := json.Unmarshal(body, &envelope); err != nil {
		return Envelope{}, fmt.Errorf("%w: %w", ErrMalformed, err)
	}
	if envelope.V != Version {
		return Envelope{}, fmt.Errorf("%w: unsupported version %d", ErrMalformed, envelope.V)
	}
	if envelope.Job == "" {
		return Envelope{}, fmt.Errorf("%w: job name is missing", ErrMalformed)
	}
	if len(bytes.TrimSpace(envelope.Payload)) == 0 {
		return Envelope{}, fmt.Errorf("%w: payload is missing", ErrMalformed)
	}
	return envelope, nil
}

// DecodePayload unmarshals an envelope payload into target.
func DecodePayload(payload json.RawMessage, target any) error {
	return json.Unmarshal(payload, target)
}
