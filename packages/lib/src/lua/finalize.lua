-- Payment succeeded: the reservation becomes a sale. The stock decrement
-- stands; we just drop the reservation record.
-- ARGV: orderId
local removed = redis.call('DEL', 'resv:' .. ARGV[1])
if removed == 1 then redis.call('INCR', 'metrics:inv:finalized') end
return removed
