-- TLA+: ReserveAtomic(s)  (spec/R01_CouponIssuance.tla)
-- Redis 는 스크립트를 원자적으로 실행하므로 아래 세 단계가 다른 요청과 섞이지 않는다.
--   if SISMEMBER(redisUsers, u)      -> DUPLICATE
--   elseif GET(redisCount) >= Limit  -> SOLD_OUT
--   else SADD(redisUsers, u); INCR(redisCount) -> OK
--
-- KEYS[1] = redisUsers (coupon:{id}:users)
-- KEYS[2] = redisCount (coupon:{id}:count)
-- ARGV[1] = u (userId)
-- ARGV[2] = Limit
-- return 0 = OK, 1 = DUPLICATE, 2 = SOLD_OUT
if redis.call('SISMEMBER', KEYS[1], ARGV[1]) == 1 then
  return 1
end
local redisCount = tonumber(redis.call('GET', KEYS[2]) or '0')
if redisCount >= tonumber(ARGV[2]) then
  return 2
end
redis.call('SADD', KEYS[1], ARGV[1])
redis.call('INCR', KEYS[2])
return 0
