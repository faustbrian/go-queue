package streamqueue

import (
	"crypto/rand"
	"encoding/hex"
	"strconv"
	"strings"
	"time"
)

const (
	// DelayedPollInterval is how often a worker moves due delayed entries
	// into its stream. A delayed entry is delivered at or after its due
	// time, normally within this interval plus the read block time.
	DelayedPollInterval = time.Second
	// DelayedMoveBatchSize bounds the entries one move command transfers.
	DelayedMoveBatchSize int64 = 100

	delayedKeySuffix = ":delayed"
	delayedIDBytes   = 16

	// ScheduleDelayedScript adds one member to the delay store.
	// KEYS[1] is the delay store; ARGV is capacity, due milliseconds, member.
	// A positive capacity bounds the number of waiting entries.
	ScheduleDelayedScript = `
local capacity = tonumber(ARGV[1])
if capacity > 0 and redis.call('ZCARD', KEYS[1]) >= capacity then return 'capacity' end
redis.call('ZADD', KEYS[1], ARGV[2], ARGV[3])
return 'ok'
`
	// MoveDueDelayedScript appends due members to the stream and removes them
	// from the delay store in one atomic step, so concurrent workers never
	// append the same member twice. KEYS[1] is the delay store and KEYS[2]
	// the stream; ARGV is now in milliseconds, batch size and stream
	// capacity. A full stream leaves the remaining members waiting. A member
	// without an identifier is appended whole so its consumer reports it as
	// malformed instead of the store silently dropping it.
	MoveDueDelayedScript = `
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2]))
local capacity = tonumber(ARGV[3])
local moved = 0
for _, member in ipairs(due) do
  if capacity > 0 and redis.call('XLEN', KEYS[2]) >= capacity then break end
  local body = member
  local separator = string.find(member, ':', 1, true)
  if separator then body = string.sub(member, separator + 1) end
  redis.call('XADD', KEYS[2], '*', 'body', body)
  redis.call('ZREM', KEYS[1], member)
  moved = moved + 1
end
return moved
`
)

// DelayedKey returns the delay store key for stream. It shares the stream's
// cluster hash slot: a stream with a hash tag keeps it, and any other stream
// name becomes the hash tag of the delay store key.
func DelayedKey(stream string) string {
	if open := strings.IndexByte(stream, '{'); open >= 0 {
		if end := strings.IndexByte(stream[open+1:], '}'); end > 0 {
			return stream + delayedKeySuffix
		}
	}
	return "{" + stream + "}" + delayedKeySuffix
}

// DelayedMember prefixes body with a random identifier so identical bodies
// remain distinct entries in the delay store.
func DelayedMember(body []byte) (string, error) {
	id := make([]byte, delayedIDBytes)
	if _, err := rand.Read(id); err != nil {
		return "", err
	}
	return hex.EncodeToString(id) + ":" + string(body), nil
}

// DelayedScore formats at as the delay store score in Unix milliseconds.
func DelayedScore(at time.Time) string {
	return strconv.FormatInt(at.UnixMilli(), 10)
}
