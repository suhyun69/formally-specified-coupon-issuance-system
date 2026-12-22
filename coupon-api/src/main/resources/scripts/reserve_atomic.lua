-- TLA+: ReserveAtomic(s)  (spec/R01_CouponIssuance.tla, R02_PerMemberLimit.tla, R03_Idempotency.tla,
--       R04_5_ReservationRecovery.tla, R05_Eligibility.tla)
-- Redis 는 스크립트를 원자적으로 실행하므로 아래 단계가 다른 요청과 섞이지 않는다.
--   if 이 요청이 선점한 자리가 있음     -> replayed 로 표시하고 그 자리를 재사용 (REPLAYED)
--   elseif ~eligible                 -> NOT_ELIGIBLE. 위 확인보다 먼저 거절하면 쿠폰이 발급될 요청에
--                                       "대상이 아님"이라고 답하게 된다 (R05_Eligibility_RejectReplay.cfg)
--   elseif FreeSlots(u) = {}         -> MEMBER_LIMIT
--   elseif GET(redisCount) >= Limit  -> SOLD_OUT
--   else 가장 작은 빈 자리를 선점하고 INCR(redisCount) -> OK
--        같은 스텝에서 미확인 목록에도 넣는다. 브로커 ack 를 받으면 settle_pending.lua 가 뺀다
--
-- KEYS[1] = redisSlots (coupon:{id}:slots), Hash
--           필드 "slot:userId", 값 "0:requestId" 또는 재사용된 뒤 "1:requestId"
-- KEYS[2] = redisCount (coupon:{id}:count)
-- KEYS[3] = redisPending (coupon:{id}:pending), Sorted Set. 원소 "slot:userId", 점수는 선점 시각(ms)
-- ARGV[1] = u (userId)
-- ARGV[2] = Limit
-- ARGV[3] = PerMemberLimit
-- ARGV[4] = requestId
-- ARGV[5] = eligible (1 = 대상 등급, 0 = 대상 아님)
-- return {코드, slot}: 0 = OK, 1 = REPLAYED, 2 = MEMBER_LIMIT, 3 = SOLD_OUT, 4 = NOT_ELIGIBLE (2 이상이면 slot = 0)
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
if ARGV[5] ~= '1' then
  return {4, 0}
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
local time = redis.call('TIME')
redis.call('ZADD', KEYS[3], time[1] * 1000 + math.floor(time[2] / 1000), free .. ':' .. ARGV[1])
return {0, free}
