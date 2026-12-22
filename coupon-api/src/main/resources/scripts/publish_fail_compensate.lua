-- TLA+: PublishFailCompensate(s)  (spec/R01_CouponIssuance.tla, R03_Idempotency.tla)
--   redisSlots' = redisSlots \ {m}
--   redisCount' = redisCount - 1
--   redisPending' = redisPending \ {m}   (R04_5_ReservationRecovery.tla)
-- 이 요청이 선점했고 재사용된 적이 없는 자리("0:requestId")일 때만 지우고 DECR 한다.
--   - 재사용됐으면("1:requestId") 다른 서버나 복구 작업이 같은 자리로 이미 발행했을 수 있으므로 지우지 않는다
--     (R03_Idempotency_CompensateReplayed.cfg 가 반례를 보여 준다).
--   - 그 사이 Redis 가 이 자리를 잃었으면 지울 것이 없다. 이때도 DECR 하면 카운터가 두 번 줄어
--     RedisConsistent 가 깨진다 (TLC 가 Redis 유실 모델에서 찾은 경우).
--
-- KEYS[1] = redisSlots, KEYS[2] = redisCount, KEYS[3] = redisPending
-- ARGV[1] = "slot:userId", ARGV[2] = requestId
-- return 1 = 보상함, 0 = 보상하지 않음
if redis.call('HGET', KEYS[1], ARGV[1]) == '0:' .. ARGV[2] then
  redis.call('HDEL', KEYS[1], ARGV[1])
  redis.call('DECR', KEYS[2])
  redis.call('ZREM', KEYS[3], ARGV[1])
  return 1
end
return 0
