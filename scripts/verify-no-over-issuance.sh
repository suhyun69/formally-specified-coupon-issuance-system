#!/usr/bin/env bash
# 실행 중인 시스템에 한도보다 많은 회원의 발급 요청을 동시에 보내고, 명세의 불변식을 확인한다.
#
#   NoOverIssuance      dbCount    <= Limit
#   RedisNoOverReserve  redisCount <= Limit
#   RedisConsistent     redisCount  = Cardinality(redisUsers)
#   (중복 요청)          이미 선점한 회원의 재요청은 모두 DUPLICATE
#
# REDIS_LOSS_USERS=N 을 주면 1차 요청 뒤 이 쿠폰의 Redis 키를 지워 명세의 RedisDataLoss 를 일으키고,
# 새 회원 N 명이 더 요청한다. Redis 는 이들을 모두 통과시키지만 DB 한도 확인이 막아야 한다.
#
# 준비: docker compose up -d
#       ./gradlew :member-api:bootRun --args='--member.seed.count=12000'
#       ./gradlew :coupon-api:bootRun
#       ./gradlew :coupon-consumer:bootRun
set -euo pipefail

COUPON_API=${COUPON_API:-http://localhost:8080}
CONSUMER_API=${CONSUMER_API:-http://localhost:8082}
USERS=${USERS:-10500}          # user-1 .. user-N (member-api 의 member.seed.count 이하)
DUPLICATES=${DUPLICATES:-500}  # 같은 회원이 한 번 더 요청하는 수
PARALLEL=${PARALLEL:-64}
COUPON_ID=${COUPON_ID:-$(date +%s)}
REDIS_LOSS_USERS=${REDIS_LOSS_USERS:-0}
# Redis 키를 지우는 명령. 기본값은 docker compose 의 redis 서비스를 쓴다.
REDIS_CLI=${REDIS_CLI:-docker compose exec -T redis redis-cli}
# 컨슈머 지연을 보는 명령. 기본값은 docker compose 의 kafka 서비스를 쓴다.
KAFKA_GROUPS=${KAFKA_GROUPS:-docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092}

json() { python3 -c "import json,sys; print(json.load(sys.stdin)$1)"; }

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

limit=$(curl -fsS "$COUPON_API/api/coupons/$COUPON_ID/reservation" | json '["limit"]')
echo ">> coupon $COUPON_ID, Limit = $limit, 회원 $USERS 명이 동시에 요청 (병렬 $PARALLEL)"

# issue <첫 번호> <끝 번호>: user-첫..user-끝 이 동시에 요청
issue() {
  seq "$1" "$2" | xargs -P "$PARALLEL" -I{} curl -s -o /dev/null -w '%{http_code}\n' \
    -X POST -H 'Content-Type: application/json' -d '{"userId":"user-{}"}' \
    "$COUPON_API/api/coupons/$COUPON_ID/issue"
}

issue 1 "$USERS" > "$work/first"
issue 1 "$DUPLICATES" > "$work/dup"

accepted=$(grep -c '^202$' "$work/first" || true)
rejected=$(grep -c '^409$' "$work/first" || true)
other=$(grep -vcE '^(202|409)$' "$work/first" || true)
dup_accepted=$(grep -c '^202$' "$work/dup" || true)
echo ">> 1차 요청: 202=$accepted 409=$rejected 기타=$other"
echo ">> 중복 요청: 202=$dup_accepted (0 이어야 함)"

# 컨슈머가 토픽의 모든 메시지를 처리하고 커밋할 때까지(지연 0) 기다린다.
# 202 응답은 브로커 ack 뒤에만 나가므로, 이 시점에는 보낸 메시지가 모두 토픽에 있다.
# DB 한도에서 거절된 메시지는 dbCount 를 바꾸지 않으므로 dbCount 로는 끝났는지 알 수 없다.
wait_consumer() {
  local lag
  for _ in $(seq 1 180); do
    lag=$($KAFKA_GROUPS --describe --group coupon-consumer 2>/dev/null \
      | awk '$2 == "coupon-issued" && $6 ~ /^[0-9]+$/ { lag += $6; n++ } END { print (n > 0 ? lag : -1) }')
    [[ "$lag" == 0 ]] && return
    sleep 1
  done
  echo ">> 컨슈머 지연이 0 이 되지 않았습니다 (마지막 값: $lag)"
  exit 1
}

echo ">> 컨슈머가 따라잡기를 기다립니다"
wait_consumer

loss_accepted=0
if (( REDIS_LOSS_USERS > 0 )); then
  echo ">> RedisDataLoss: coupon:{$COUPON_ID}:* 키를 지웁니다"
  $REDIS_CLI DEL "coupon:{$COUPON_ID}:count" "coupon:{$COUPON_ID}:users" > /dev/null
  first=$(( USERS + 1 ))
  last=$(( USERS + REDIS_LOSS_USERS ))
  issue "$first" "$last" > "$work/loss"
  loss_accepted=$(grep -c '^202$' "$work/loss" || true)
  echo ">> 유실 뒤 새 회원 $REDIS_LOSS_USERS 명 요청: Redis 통과(202)=$loss_accepted"
  echo ">> 컨슈머가 따라잡기를 기다립니다"
  wait_consumer
fi

reservation=$(curl -fsS "$COUPON_API/api/coupons/$COUPON_ID/reservation")
redis_count=$(echo "$reservation" | json '["redisCount"]')
redis_users=$(echo "$reservation" | json '["redisUsers"]')
db=$(curl -fsS "$CONSUMER_API/api/issued-coupons/$COUPON_ID/count" | json '["dbCount"]')
echo ">> redisCount=$redis_count redisUsers=$redis_users dbCount=$db"

fail=0
check() { if eval "$2"; then echo "   OK   $1"; else echo "   FAIL $1"; fail=1; fi; }
check "NoOverIssuance      (dbCount $db <= Limit $limit)"              "[[ $db -le $limit ]]"
check "RedisNoOverReserve  (redisCount $redis_count <= Limit $limit)"  "[[ $redis_count -le $limit ]]"
check "RedisConsistent     (redisCount = redisUsers)"                  "[[ $redis_count -eq $redis_users ]]"
if (( REDIS_LOSS_USERS == 0 )); then
  # Redis 유실 뒤에는 명세에서도 요구하지 않는다 (redisDataLosses = 0 => ...)
  check "IssuedOnlyIfReserved(dbCount <= redisCount)"                  "[[ $db -le $redis_count ]]"
fi
check "중복 요청은 발급되지 않음"                                          "[[ $dup_accepted -eq 0 ]]"
if (( USERS >= limit )); then
  check "한도까지는 모두 발급 (dbCount = Limit)"                          "[[ $db -eq $limit ]]"
fi
exit $fail
