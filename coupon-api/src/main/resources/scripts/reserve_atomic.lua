-- TLA+: ReserveAtomic(s)  (spec/R01_CouponIssuance.tla, spec/R02_PerMemberLimit.tla)
-- Redis 는 스크립트를 원자적으로 실행하므로 아래 단계가 다른 요청과 섞이지 않는다.
--   if FreeSlots(u) = {}             -> MEMBER_LIMIT
--   elseif GET(redisCount) >= Limit  -> SOLD_OUT
--   else SADD(redisSlots, <<slot, u>>); INCR(redisCount) -> OK   (slot = 가장 작은 빈 자리)
--
-- KEYS[1] = redisSlots (coupon:{id}:slots), 원소는 "slot:userId"
-- KEYS[2] = redisCount (coupon:{id}:count)
-- ARGV[1] = u (userId)
-- ARGV[2] = Limit
-- ARGV[3] = PerMemberLimit
-- return 양수 = 선점한 slot, 0 = MEMBER_LIMIT, -1 = SOLD_OUT
local slot = 0
for i = 1, tonumber(ARGV[3]) do
  if redis.call('SISMEMBER', KEYS[1], i .. ':' .. ARGV[1]) == 0 then
    slot = i
    break
  end
end
if slot == 0 then
  return 0
end
local redisCount = tonumber(redis.call('GET', KEYS[2]) or '0')
if redisCount >= tonumber(ARGV[2]) then
  return -1
end
redis.call('SADD', KEYS[1], slot .. ':' .. ARGV[1])
redis.call('INCR', KEYS[2])
return slot
