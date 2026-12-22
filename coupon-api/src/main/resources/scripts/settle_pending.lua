-- TLA+: SettleReservation(s), SettlePending(c)  (spec/R04_5_ReservationRecovery.tla)
--   redisPending' = redisPending \ {m}
-- 브로커 ack 를 받은 선점을 미확인 목록에서 뺀다. 그 요청이 아직 자리를 쥐고 있을 때만 뺀다.
-- Redis 유실 뒤 다른 요청이 같은 자리를 선점했으면 그 요청의 기록이므로 건드리지 않는다.
--
-- KEYS[1] = redisSlots, KEYS[2] = redisPending, ARGV[1] = "slot:userId", ARGV[2] = requestId
-- return 1 = 목록에서 뺌, 0 = 뺄 것이 없음
local value = redis.call('HGET', KEYS[1], ARGV[1])
if value and string.sub(value, 3) == ARGV[2] then
  return redis.call('ZREM', KEYS[2], ARGV[1])
end
return 0
