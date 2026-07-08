-- Sliding-window rate limiter on a sorted set of request timestamps.
-- ARGV: key, nowMs, windowMs, limit
local k = 'rl:' .. ARGV[1]
redis.call('ZREMRANGEBYSCORE', k, '-inf', tonumber(ARGV[2]) - tonumber(ARGV[3]))
if redis.call('ZCARD', k) >= tonumber(ARGV[4]) then return 0 end
redis.call('ZADD', k, ARGV[2], ARGV[2] .. '-' .. math.random(1000000))
redis.call('PEXPIRE', k, ARGV[3])
return 1
