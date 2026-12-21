-- TLA+: PublishFailCompensate(s)  (spec/CouponIssuance.tla)
--   redisUsers' = redisUsers \ {u}
--   redisCount' = redisCount - 1
-- 명세에서는 이 액션이 실행될 때 u 가 항상 redisUsers 에 있다(RedisConsistent).
-- 구현은 같은 보상이 두 번 실행되어도 카운터가 두 번 줄지 않도록 SREM 결과로 한 번 더 막는다.
--
-- KEYS[1] = redisUsers, KEYS[2] = redisCount, ARGV[1] = u
-- return 1 = 보상함, 0 = 선점이 없어 아무것도 하지 않음
if redis.call('SREM', KEYS[1], ARGV[1]) == 1 then
  redis.call('DECR', KEYS[2])
  return 1
end
return 0
