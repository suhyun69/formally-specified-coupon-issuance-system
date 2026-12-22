-- TLA+: ReserveAtomic(s)  (spec/R01_CouponIssuance.tla, R02_PerMemberLimit.tla, R02_5_RequestRetry.tla)
-- Redis 는 스크립트를 원자적으로 실행하므로 아래 단계가 다른 요청과 섞이지 않는다.
--   if 이 요청이 선점한 자리가 있음     -> replayed 로 표시하고 그 자리를 재사용 (REPLAYED)
--   elseif FreeSlots(u) = {}         -> MEMBER_LIMIT
--   elseif GET(redisCount) >= Limit  -> SOLD_OUT
--   else 가장 작은 빈 자리를 선점하고 INCR(redisCount) -> OK
--
-- KEYS[1] = redisSlots (coupon:{id}:slots), Hash
--           필드 "slot:userId", 값 "0:requestId" 또는 재사용된 뒤 "1:requestId"
-- KEYS[2] = redisCount (coupon:{id}:count)
-- ARGV[1] = u (userId)
-- ARGV[2] = Limit
-- ARGV[3] = PerMemberLimit
-- ARGV[4] = requestId
-- return {코드, slot}: 0 = OK, 1 = REPLAYED, 2 = MEMBER_LIMIT, 3 = SOLD_OUT (2, 3 이면 slot = 0)
local free = 0
for i = 1, tonumber(ARGV[3]) do
  local field = i .. ':' .. ARGV[1]
  local value = redis.call('HGET', KEYS[1], field)
  if not value then
    if free == 0 then
      free = i
    end
  elseif string.sub(value, 3) == ARGV[4] then
    redis.call('HSET', KEYS[1], field, '1:' .. ARGV[4])
    return {1, i}
  end
end
if free == 0 then
  return {2, 0}
end
local redisCount = tonumber(redis.call('GET', KEYS[2]) or '0')
if redisCount >= tonumber(ARGV[2]) then
  return {3, 0}
end
redis.call('HSET', KEYS[1], free .. ':' .. ARGV[1], '0:' .. ARGV[4])
redis.call('INCR', KEYS[2])
return {0, free}
