-- TLA+: ClaimPending(c)  (spec/R04_5_ReservationRecovery.tla)
-- 선점한 지(또는 마지막으로 고른 지) 일정 시간이 지난 미확인 선점을 하나 고른다. 오래된 것부터 고른다.
--   - 고른 자리는 replayed("1:")로 표시한다. 느리게 처리하던 서버가 이 자리를 보상하지 못하게 하기 위해서다
--     (R04_5_ReservationRecovery_NoMark.cfg 가 반례를 보여 준다).
--   - 목록에서 빼지 않고 시각만 지금으로 바꾼다. 발행하기 전에 죽어도 시간이 지나면 다시 고른다
--     (R04_5_ReservationRecovery_SettleBeforePublish.cfg 가 반례를 보여 준다).
--   - 자리가 이미 없으면(Redis 유실) 목록에서만 뺀다.
--
-- KEYS[1] = redisSlots, KEYS[2] = redisPending
-- ARGV[1] = 기다릴 시간(ms)
-- return {"slot:userId", requestId}, 고를 것이 없으면 {}
local time = redis.call('TIME')
local now = time[1] * 1000 + math.floor(time[2] / 1000)
local due = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', now - tonumber(ARGV[1]), 'LIMIT', 0, 100)
for _, field in ipairs(due) do
  local value = redis.call('HGET', KEYS[1], field)
  if value then
    local requestId = string.sub(value, 3)
    redis.call('HSET', KEYS[1], field, '1:' .. requestId)
    redis.call('ZADD', KEYS[2], now, field)
    return {field, requestId}
  end
  redis.call('ZREM', KEYS[2], field)
end
return {}
