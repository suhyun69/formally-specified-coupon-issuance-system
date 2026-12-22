#!/usr/bin/env bash
# 캠페인을 하나 만들어 시작한 뒤, 한도보다 많은 발급 요청을 동시에 보내고 명세의 불변식을 확인한다.
#
#   NoOverIssuance      dbCount    <= Limit
#   QuantityMatchesCoupons  차감된 수량(campaign.issued) = 생성된 쿠폰 수(dbCount)
#   RedisNoOverReserve  redisCount <= Limit
#   RedisConsistent     redisCount  = Cardinality(redisSlots)
#   (미확인 선점 없음)     장애가 없었으면 모든 선점의 발행이 확인됨
#   MemberLimit         같은 회원이 동시에 여러 번 요청해도 PerMemberLimit 장까지만
#   OneIssuePerRequest  같은 요청 ID 로 동시에, 매진 뒤에 다시 보내도 한 장만
#   (한도 고정)          시작한 캠페인의 한도 변경은 거절됨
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
TOTAL_LIMIT=${TOTAL_LIMIT:-10000}          # 캠페인의 총 한도
PER_MEMBER_LIMIT=${PER_MEMBER_LIMIT:-1}    # 캠페인의 회원별 한도
REPEAT_USERS=${REPEAT_USERS:-100}          # 회원별 한도보다 많이(+3번) 동시에 요청하는 회원 수
RETRY_USERS=${RETRY_USERS:-100}            # 같은 요청 ID 로 동시에 5번 보내는 회원 수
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

if (( REPEAT_USERS * PER_MEMBER_LIMIT + RETRY_USERS > TOTAL_LIMIT || REPEAT_USERS + RETRY_USERS > USERS )); then
  echo "REPEAT_USERS, RETRY_USERS 가 너무 큽니다"; exit 2
fi

campaign() { curl -sS -o /dev/null -w '%{http_code}' -X "$1" -H 'Content-Type: application/json' ${3:+-d "$3"} "$CONSUMER_API/api/campaigns$2"; }

limits="\"totalLimit\":$TOTAL_LIMIT,\"perMemberLimit\":$PER_MEMBER_LIMIT"
[[ $(campaign POST "" "{\"couponId\":$COUPON_ID,\"name\":\"verify\",$limits}") == 201 ]] || { echo "캠페인을 만들지 못했습니다"; exit 1; }

# request: 표준 입력의 "회원번호 요청ID" 마다 발급을 동시에 요청하고 HTTP 상태를 출력
request() {
  awk -v url="$COUPON_API/api/coupons/$COUPON_ID/issue" '{
    if (NR > 1) print "next"
    printf "url = \"%s\"\nheader = \"Content-Type: application/json\"\noutput = \"/dev/null\"\n", url
    printf "data = \"{\\\"userId\\\":\\\"user-%s\\\",\\\"requestId\\\":\\\"%s\\\"}\"\nwrite-out = \"%%{http_code}\\n\"\n", $1, $2
  }' > "$work/requests"
  curl -s --parallel --parallel-max "$PARALLEL" -K "$work/requests" || true
}

# issued_exactly <첫 회원> <끝 회원> <장수>: DB 발급 수가 정확히 그 장수인 회원의 수
issued_exactly() {
  curl -fsS -w '\n' "$CONSUMER_API/api/issued-coupons/$COUPON_ID/members/user-[$1-$2]/count" \
    | grep -cE "\"issued\":$3[,}]" || true
}

before_start=$(echo "1 before-start" | request)
[[ $(campaign POST "/$COUPON_ID/start") == 200 ]] || { echo "캠페인을 시작하지 못했습니다"; exit 1; }
change_after_start=$(campaign PUT "/$COUPON_ID/limits" "{\"totalLimit\":$((TOTAL_LIMIT + 1)),\"perMemberLimit\":$PER_MEMBER_LIMIT}")

limit=$(curl -fsS "$COUPON_API/api/coupons/$COUPON_ID/reservation" | json '["limit"]')
echo ">> coupon $COUPON_ID, Limit = $limit, PerMemberLimit = $PER_MEMBER_LIMIT, 회원 $USERS 명 (병렬 $PARALLEL)"

# 매진 전에 같은 회원이 연달아 (= 동시에) 여러 번 요청한다. 매진 뒤에는 SOLD_OUT 과 구분되지 않는다.
seq 1 "$REPEAT_USERS" | awk -v n=$((PER_MEMBER_LIMIT + 3)) '{ for (i = 0; i < n; i++) print $1, "r" i }' | request > "$work/repeat"

# 응답을 받지 못한 클라이언트처럼 같은 요청 ID 로 여러 번 보낸다. 처리 중인 앞선 요청과 겹친다.
retry_first=$((REPEAT_USERS + 1))
retry_last=$((REPEAT_USERS + RETRY_USERS))
seq "$retry_first" "$retry_last" | awk '{ for (i = 0; i < 5; i++) print $1, "retry" }' | request > "$work/retry"

seq "$((retry_last + 1))" "$USERS" | awk '{ print $1, "r0" }' | request > "$work/first"

# 나머지 요청이 끝난 (보통 매진된) 뒤에 온 재시도도 원래 결과를 받아야 한다.
seq "$retry_first" "$retry_last" | awk '{ print $1, "retry" }' | request >> "$work/retry"

repeat_accepted=$(grep -c '^202$' "$work/repeat" || true)
accepted=$(grep -c '^202$' "$work/first" || true)
retry_accepted=$(grep -c '^202$' "$work/retry" || true)
rejected=$(grep -c '^409$' "$work/first" || true)
other=$(grep -vcE '^(202|409)$' "$work/first" || true)
echo ">> 반복 요청: 회원 $REPEAT_USERS 명이 $((PER_MEMBER_LIMIT + 3))번씩, 202=$repeat_accepted"
echo ">> 재시도: 회원 $RETRY_USERS 명이 같은 요청 ID 로 6번씩, 202=$retry_accepted"
echo ">> 나머지 요청: 202=$accepted 409=$rejected 기타=$other"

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
  $REDIS_CLI DEL "coupon:{$COUPON_ID}:count" "coupon:{$COUPON_ID}:slots" "coupon:{$COUPON_ID}:pending" > /dev/null
  first=$(( USERS + 1 ))
  last=$(( USERS + REDIS_LOSS_USERS ))
  seq "$first" "$last" | awk '{ print $1, "r0" }' | request > "$work/loss"
  loss_accepted=$(grep -c '^202$' "$work/loss" || true)
  echo ">> 유실 뒤 새 회원 $REDIS_LOSS_USERS 명 요청: Redis 통과(202)=$loss_accepted"
  echo ">> 컨슈머가 따라잡기를 기다립니다"
  wait_consumer
fi

reservation=$(curl -fsS "$COUPON_API/api/coupons/$COUPON_ID/reservation")
redis_count=$(echo "$reservation" | json '["redisCount"]')
redis_pending=$(echo "$reservation" | json '["redisPending"]')
redis_slots=$(echo "$reservation" | json '["redisSlots"]')
counts=$(curl -fsS "$CONSUMER_API/api/issued-coupons/$COUPON_ID/count")
db=$(echo "$counts" | json '["dbCount"]')
taken=$(echo "$counts" | json '["campaignIssued"]')
echo ">> redisCount=$redis_count redisSlots=$redis_slots redisPending=$redis_pending dbCount=$db campaignIssued=$taken"

member_ok=$(issued_exactly 1 "$REPEAT_USERS" "$PER_MEMBER_LIMIT")
retry_ok=$(issued_exactly "$retry_first" "$retry_last" 1)

fail=0
check() { if eval "$2"; then echo "   OK   $1"; else echo "   FAIL $1"; fail=1; fi; }
check "NoOverIssuance      (dbCount $db <= Limit $limit)"              "[[ $db -le $limit ]]"
check "QuantityMatchesCoupons (차감 수량 $taken = 쿠폰 수 $db)"          "[[ $taken -eq $db ]]"
check "RedisNoOverReserve  (redisCount $redis_count <= Limit $limit)"  "[[ $redis_count -le $limit ]]"
check "RedisConsistent     (redisCount = redisSlots)"                  "[[ $redis_count -eq $redis_slots ]]"
check "미확인 선점이 남지 않음 (redisPending $redis_pending = 0)"           "[[ $redis_pending -eq 0 ]]"
if (( REDIS_LOSS_USERS == 0 )); then
  # Redis 유실 뒤에는 명세에서도 요구하지 않는다 (redisDataLosses = 0 => ...)
  check "IssuedOnlyIfReserved(dbCount <= redisCount)"                  "[[ $db -le $redis_count ]]"
fi
check "MemberLimit         (반복 요청 회원 $member_ok/$REPEAT_USERS 명이 정확히 $PER_MEMBER_LIMIT 장)" "[[ $member_ok -eq $REPEAT_USERS && $repeat_accepted -eq $((REPEAT_USERS * PER_MEMBER_LIMIT)) ]]"
check "OneIssuePerRequest  (재시도 회원 $retry_ok/$RETRY_USERS 명이 정확히 1 장, 응답은 모두 202)" "[[ $retry_ok -eq $RETRY_USERS && $retry_accepted -eq $((RETRY_USERS * 6)) ]]"
check "시작 전 요청은 거절됨 (409)"                                       "[[ $before_start -eq 409 ]]"
check "시작한 뒤 한도 변경은 거절됨 (409)"                                 "[[ $change_after_start -eq 409 ]]"
if (( USERS - REPEAT_USERS + REPEAT_USERS * PER_MEMBER_LIMIT >= limit )); then
  check "한도까지는 모두 발급 (dbCount = Limit)"                          "[[ $db -eq $limit ]]"
fi
exit $fail
