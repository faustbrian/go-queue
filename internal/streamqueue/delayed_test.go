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
		"open{only":     "{open{only}:delayed",
		"x{}y{z}":       "",
		"{}jobs":        "",
		"x}y":           "",
		"":              "",
	} {
		key, err := DelayedKey(stream)
		if want == "" {
			assert.ErrorIs(t, err, ErrDelayedStreamName, stream)
			assert.Empty(t, key, stream)
			continue
		}
		require.NoError(t, err, stream)
		assert.Equal(t, want, key, stream)
		assert.Equal(t, hashSlotContent(stream), hashSlotContent(key), stream)
	}
}

// hashSlotContent returns the part of key that Redis Cluster hashes.
func hashSlotContent(key string) string {
	open := strings.IndexByte(key, '{')
	if open < 0 {
		return key
	}
	end := strings.IndexByte(key[open+1:], '}')
	if end <= 0 {
		return key
	}
	return key[open+1 : open+1+end]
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

func TestDelayedScoreRoundsUpToTheNextMillisecond(t *testing.T) {
	whole := time.Date(2030, time.January, 2, 3, 4, 5, 678_000_000, time.UTC)

	assert.Equal(t, "1893553445678", DelayedScore(whole))
	assert.Equal(t, "1893553445679", DelayedScore(whole.Add(500*time.Microsecond)),
		"a due time at x.5 ms must not become due at x ms")
	assert.Equal(t, "1893553445679", DelayedScore(whole.Add(time.Nanosecond)))
}

// TestMoveDueDelayedScriptReadsOneMemberPerIteration pins the script shape that
// bounds what one call reads: a single due member is fetched inside the loop,
// never a whole batch up front. miniredis cannot measure script memory, so the
// shape is the evidence.
func TestMoveDueDelayedScriptReadsOneMemberPerIteration(t *testing.T) {
	loop := strings.Index(MoveDueDelayedScript, "while moved < limit do")
	fetch := strings.Index(MoveDueDelayedScript, "redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, 1)")

	require.GreaterOrEqual(t, loop, 0, "the script must loop over members")
	require.Greater(t, fetch, loop, "the single-member fetch must sit inside the loop")
	assert.Equal(t, 1, strings.Count(MoveDueDelayedScript, "ZRANGEBYSCORE"))
	assert.NotContains(t, MoveDueDelayedScript, "'LIMIT', 0, limit")
}
