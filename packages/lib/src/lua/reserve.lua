-- Atomically reserve stock for an order. The check-and-decrement happening
-- in one script is the entire no-oversell guarantee: no two orders can both
-- observe the last unit.
-- ARGV: productId, orderId, qty, now
local stockKey = 'stock:' .. ARGV[1]
local stock = redis.call('GET', stockKey)
if not stock then return 'no_product' end
if redis.call('EXISTS', 'resv:' .. ARGV[2]) == 1 then return 'duplicate' end
local qty = tonumber(ARGV[3])
if tonumber(stock) < qty then
  redis.call('INCR', 'metrics:inv:rejected')
  return 'insufficient'
end
redis.call('DECRBY', stockKey, qty)
redis.call('HSET', 'resv:' .. ARGV[2], 'productId', ARGV[1], 'qty', ARGV[3], 'at', ARGV[4])
redis.call('EXPIRE', 'resv:' .. ARGV[2], 3600)
redis.call('INCR', 'metrics:inv:reserved')
return 'reserved'
