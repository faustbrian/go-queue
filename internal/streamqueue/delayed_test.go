package streamqueue

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDelayedKeySharesTheStreamHashSlot(t *testing.T) {
	for stream, want := range map[string]string{
		"jobs":          "{jobs}:delayed",
		"{tenant}:jobs": "{tenant}:jobs:delayed",
		"a{b}c":         "a{b}c:delayed",
		"{}jobs":        "{{}jobs}:delayed",
		"open{only":     "{open{only}:delayed",
	} {
		assert.Equal(t, want, DelayedKey(stream), stream)
	}
}

func TestDelayedMemberIsUniqueAndKeepsTheBody(t *testing.T) {
	body := []byte("payload:with:colons")

	first, err := DelayedMember(body)
	require.NoError(t, err)
	second, err := DelayedMember(body)
	require.NoError(t, err)

	assert.NotEqual(t, first, second)
	for _, member := range []string{first, second} {
		id, rest, ok := strings.Cut(member, ":")
		require.True(t, ok)
		assert.Len(t, id, 2*delayedIDBytes)
		assert.Equal(t, string(body), rest)
	}
}

func TestDelayedScoreIsUnixMilliseconds(t *testing.T) {
	at := time.Date(2030, time.January, 2, 3, 4, 5, 678_900_000, time.UTC)

	assert.Equal(t, "1893553445678", DelayedScore(at))
}
