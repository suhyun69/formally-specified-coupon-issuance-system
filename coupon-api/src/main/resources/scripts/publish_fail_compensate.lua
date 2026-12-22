-- TLA+: PublishFailCompensate(s)  (spec/R01_CouponIssuance.tla)
--   redisSlots' = redisSlots \ {m}
--   redisCount' = redisCount - 1
-- 명세의 Compensate(m): SREM 이 실제로 지웠을 때만 DECR 한다.
-- 그 사이 Redis 가 이 자리를 잃었으면 아무것도 하지 않는다. 이 조건이 없으면 카운터가 두 번 줄어
-- RedisConsistent 가 깨진다 (TLC 가 Redis 유실 모델에서 찾은 경우).
--
-- KEYS[1] = redisSlots, KEYS[2] = redisCount, ARGV[1] = "slot:userId"
-- return 1 = 보상함, 0 = 선점이 없어 아무것도 하지 않음
if redis.call('SREM', KEYS[1], ARGV[1]) == 1 then
  redis.call('DECR', KEYS[2])
  return 1
end
return 0
