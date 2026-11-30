-- Event-time sliding window over a Redis sorted set (member = event id, score = event time in ms).
--
-- Adds one event and returns the largest number of events that fit inside ANY window of length `window`
-- that contains this event: max over anchors a with a <= t < a + window of |{ e : a <= e < a + window }|.
-- Evaluating "windows that contain the new event" (not "the window ending at the new event") makes the
-- result independent of arrival order: whichever event of a burst arrives last sees the whole burst.
--
-- KEYS[1]  sorted set key
-- ARGV[1]  event time, milliseconds since the epoch
-- ARGV[2]  member (the event id; re-adding the same id never double counts)
-- ARGV[3]  window length in milliseconds
-- ARGV[4]  key time-to-live in milliseconds
--
-- Retention: entries older than (newest score - 2 * window) are dropped, so events up to one full window late
-- are still counted exactly, and the set cannot grow without bound.

local key = KEYS[1]
local eventTime = tonumber(ARGV[1])
local member = ARGV[2]
local window = tonumber(ARGV[3])
local ttl = tonumber(ARGV[4])

local function fmt(n)
  return string.format('%.0f', n)
end

redis.call('ZADD', key, eventTime, member)
redis.call('PEXPIRE', key, ttl)

local newest = redis.call('ZREVRANGE', key, 0, 0, 'WITHSCORES')
if #newest == 2 then
  redis.call('ZREMRANGEBYSCORE', key, '-inf', '(' .. fmt(tonumber(newest[2]) - 2 * window))
end

-- Only events strictly inside (t - window, t + window) can share a window with the new event.
local entries = redis.call('ZRANGEBYSCORE', key, '(' .. fmt(eventTime - window), '(' .. fmt(eventTime + window), 'WITHSCORES')
local n = #entries / 2
local scores = {}
for i = 1, n do
  scores[i] = tonumber(entries[2 * i])
end

local best = 0
local j = 1
for i = 1, n do
  if scores[i] <= eventTime then
    if j < i then
      j = i
    end
    while j + 1 <= n and scores[j + 1] < scores[i] + window do
      j = j + 1
    end
    local count = j - i + 1
    if count > best then
      best = count
    end
  end
end

-- The event itself always counts (it may have been pruned if it is more than two windows late).
if best < 1 then
  best = 1
end
return best
