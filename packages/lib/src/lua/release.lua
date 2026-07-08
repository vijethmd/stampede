-- Compensating action: payment failed, so return the reserved units to
-- stock. Idempotent - releasing a missing reservation is a no-op.
-- ARGV: orderId
local key = 'resv:' .. ARGV[1]
local resv = redis.call('HGETALL', key)
if #resv == 0 then return 'noop' end
local h = {}
for i = 1, #resv, 2 do h[resv[i]] = resv[i + 1] end
redis.call('INCRBY', 'stock:' .. h['productId'], tonumber(h['qty']))
redis.call('DEL', key)
redis.call('INCR', 'metrics:inv:released')
return 'released'
