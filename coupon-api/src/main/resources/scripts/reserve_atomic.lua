-- TLA+: ReserveAtomic(s)  (spec/R01_CouponIssuance.tla, R02_PerMemberLimit.tla, R03_Idempotency.tla,
--       R04_5_ReservationRecovery.tla, R05_Eligibility.tla,
--       R06_IssuePeriod.tla, R07_CampaignState.tla)
-- Redis 는 스크립트를 원자적으로 실행하므로 아래 단계가 다른 요청과 섞이지 않는다.
--   if 이 요청이 선점한 자리가 있음     -> replayed 로 표시하고 그 자리를 재사용 (REPLAYED)
--   elseif now >= validUntil         -> LEASE_EXPIRED. 읽은 지 오래된 상태로는 판정하지 않는다
--   elseif state = PAUSED            -> PAUSED
--   elseif state = ENDED             -> ENDED
--   elseif now < OpensAt             -> NOT_OPEN
--   elseif now >= ClosesAt           -> CLOSED
--   elseif ~eligible                 -> NOT_ELIGIBLE
--        위 거절은 반드시 선점 기록을 확인한 뒤에 한다. 먼저 거절하면 쿠폰이 발급될 요청에
--        "받을 수 없음"이라고 답하게 된다 (R05_Eligibility_RejectReplay.cfg, R06_IssuePeriod_RejectReplay.cfg,
--        R07_CampaignState_RejectReplay.cfg)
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
-- ARGV[6] = OpensAt (ms), ARGV[7] = ClosesAt (ms, 포함하지 않음). 빈 문자열이면 제한 없음
--   now 는 이 스크립트가 읽는 Redis 시계다. 서버가 미리 확인하고 넘기면 그 사이 종료 시각이 지날 수 있다
--   (R06_IssuePeriod_CheckBeforeReserve.cfg)
-- ARGV[8] = 캠페인 상태를 믿어도 되는 마지막 시각 (ms, 포함하지 않음), ARGV[9] = 캠페인 상태
--   만료도 여기서 확인해야 서버가 멈췄다 깨어나도 옛 상태로 선점하지 않는다 (R07_CampaignState_ReadOnce.cfg)
-- return {코드, slot}: 0 = OK, 1 = REPLAYED, 2 = MEMBER_LIMIT, 3 = SOLD_OUT, 4 = NOT_ELIGIBLE,
--   5 = NOT_OPEN, 6 = CLOSED, 7 = LEASE_EXPIRED, 8 = PAUSED, 9 = ENDED (2 이상이면 slot = 0)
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
local time = redis.call('TIME')
local now = time[1] * 1000 + math.floor(time[2] / 1000)
if now >= tonumber(ARGV[8]) then
  return {7, 0}
end
if ARGV[9] == 'PAUSED' then
  return {8, 0}
end
if ARGV[9] ~= 'ACTIVE' then
  return {9, 0}
end
if ARGV[6] ~= '' and now < tonumber(ARGV[6]) then
  return {5, 0}
end
if ARGV[7] ~= '' and now >= tonumber(ARGV[7]) then
  return {6, 0}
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
redis.call('ZADD', KEYS[3], now, free .. ':' .. ARGV[1])
return {0, free}
