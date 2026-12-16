package streamqueue

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"time"
)

// ErrDelayedStreamName reports a stream name whose delay store could not share
// its cluster hash slot.
var ErrDelayedStreamName = errors.New(
	"delayed dispatch needs a stream name without '}' unless it has a non-empty {hash tag}",
)

const (
	// DelayedPollInterval is how often a worker moves due delayed entries
	// into its stream. A delayed entry is delivered at or after its due
	// time, normally within this interval plus the read block time.
	DelayedPollInterval = time.Second
	// DefaultDelayedMaxLength is the default number of jobs a stream's delay
	// store holds before delayed dispatch is rejected. It is separate from
	// the stream's own capacity, so far-future jobs cannot fill the ready
	// stream's admission limit.
	DefaultDelayedMaxLength int64 = 100_000
	// DelayedMoveBatchSize bounds the entries one move command transfers.
	DelayedMoveBatchSize int64 = 100
	// DefaultDelayedMoveMaxBytes bounds the payload bytes one move command
	// appends. The command reads due members one at a time, so it reads at
	// most one member past the bound. A single job larger than the bound
	// still moves, on its own.
	DefaultDelayedMoveMaxBytes int64 = 4 << 20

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
	// append the same member twice. Due means a score at or below the server's
	// TIME in milliseconds, so every worker compares against one clock. It
	// first enables effect replication, which Redis 5.0 to 6.2 need before a
	// write that follows TIME; Redis 7 and Valkey treat the call as a no-op.
	// KEYS[1] is the delay store and KEYS[2] the stream; ARGV is batch size,
	// stream capacity and the batch byte bound. It fetches one due member per
	// iteration, so a call holds and reads at most one member past the bound.
	// A batch stops before the job that would take its payload bytes over the
	// bound, but always moves at least one job. The script returns the number moved and 1 when it stopped
	// at the count or byte bound, so more due jobs may be waiting, or 0 when
	// nothing due is left or the stream is full. A full stream leaves the
	// remaining members waiting. A member without an identifier is appended
	// whole so its consumer reports it as malformed instead of the store
	// silently dropping it.
	MoveDueDelayedScript = `
redis.replicate_commands()
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local limit = tonumber(ARGV[1])
local capacity = tonumber(ARGV[2])
local maxBytes = tonumber(ARGV[3])
local moved = 0
local bytes = 0
local more = 0
while moved < limit do
  if capacity > 0 and redis.call('XLEN', KEYS[2]) >= capacity then break end
  local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, 1)
  local member = due[1]
  if not member then break end
  local body = member
  local separator = string.find(member, ':', 1, true)
  if separator then body = string.sub(member, separator + 1) end
  if moved > 0 and bytes + string.len(body) > maxBytes then
    more = 1
    break
  end
  redis.call('XADD', KEYS[2], '*', 'body', body)
  redis.call('ZREM', KEYS[1], member)
  moved = moved + 1
  bytes = bytes + string.len(body)
end
if more == 0 and moved == limit then more = 1 end
return {moved, more}
`
)

// DelayedKey returns the delay store key for stream. It shares the stream's
// cluster hash slot: a stream with a hash tag keeps it, and any other stream
// name becomes the hash tag of the delay store key. A stream name containing
// '}' without a valid hash tag cannot share its slot and returns
// ErrDelayedStreamName, as does an empty stream name.
func DelayedKey(stream string) (string, error) {
	if stream == "" {
		return "", ErrDelayedStreamName
	}
	if open := strings.IndexByte(stream, '{'); open >= 0 {
		if end := strings.IndexByte(stream[open+1:], '}'); end > 0 {
			return stream + delayedKeySuffix, nil
		}
	}
	if strings.IndexByte(stream, '}') >= 0 {
		return "", ErrDelayedStreamName
	}
	return "{" + stream + "}" + delayedKeySuffix, nil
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

// DelayedScore formats at as the delay store score in Unix milliseconds,
// rounded up so a job is never due before at.
func DelayedScore(at time.Time) string {
	milliseconds := at.UnixMilli()
	if at.Sub(time.UnixMilli(milliseconds)) > 0 {
		milliseconds++
	}
	return strconv.FormatInt(milliseconds, 10)
}
