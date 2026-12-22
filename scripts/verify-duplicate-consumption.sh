#!/usr/bin/env bash
# 발급이 끝난 이벤트를 토픽에 여러 번 다시 넣고, Redis 가 자리를 잃게 한 뒤 새로 요청해 명세 R09 의 성질을 확인한다.
#
#   OneIssuePerRequest      같은 이벤트를 몇 번 소비해도 요청 하나에 쿠폰은 한 장
#   QuantityMatchesCoupons  중복 소비가 발급 수량을 다시 차감하지 않음
#   RejectedOnlyAtLimit     Redis 유실로 자리가 겹쳐도, 회원별 한도(2장)가 남아 있으면 발급됨
#   MemberLimit             회원별 한도를 넘지는 않음
#
# 준비는 verify-no-over-issuance.sh 와 같다.
# 주의: coupon-issued 토픽을 처음부터 읽고, 이 쿠폰의 메시지를 다시 넣고 Redis 키를 지운다. 운영 토픽에는 실행하지 않는다.
set -euo pipefail

COUPON_API=${COUPON_API:-http://localhost:8080}
CONSUMER_API=${CONSUMER_API:-http://localhost:8082}
USERS=${USERS:-500}            # user-1 .. user-N 이 한 장씩 요청
COPIES=${COPIES:-3}            # 이벤트마다 다시 넣는 횟수
COUPON_ID=${COUPON_ID:-$(date +%s)}
KAFKA_EXEC=${KAFKA_EXEC:-docker compose exec -T kafka}

# Redis 키를 지우는 명령. 기본값은 docker compose 의 redis 서비스를 쓴다.
REDIS_CLI=${REDIS_CLI:-docker compose exec -T redis redis-cli}

BIN=/opt/kafka/bin
json() { python3 -c "import json,sys; print(json.load(sys.stdin)['$1'])"; }
counts() { curl -fsS "$CONSUMER_API/api/issued-coupons/$COUPON_ID/count"; }
lag() {
  $KAFKA_EXEC $BIN/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group coupon-consumer 2>/dev/null </dev/null \
    | awk '$2 == "coupon-issued" && $6 ~ /^[0-9]+$/ { lag += $6; n++ } END { print (n > 0 ? lag : -1) }'
}
wait_consumer() {
  for _ in $(seq 1 60); do [[ $(lag) == 0 ]] && return; sleep 1; done
  echo ">> 컨슈머 지연이 0 이 되지 않았습니다"; exit 1
}
events() {   # 이 쿠폰의 이벤트를 "키<TAB>값" 으로 출력
  $KAFKA_EXEC $BIN/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic coupon-issued --from-beginning \
    --timeout-ms 5000 --property print.key=true 2>/dev/null </dev/null | grep "\"couponId\":$COUPON_ID," || true
}
produce() {
  $KAFKA_EXEC $BIN/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic coupon-issued \
    --property parse.key=true >/dev/null 2>&1
}

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

curl -fsS -o /dev/null -X POST -H 'Content-Type: application/json' \
  -d "{\"couponId\":$COUPON_ID,\"name\":\"duplicate\",\"totalLimit\":$((USERS * 4)),\"perMemberLimit\":2}" "$CONSUMER_API/api/campaigns"
curl -fsS -o /dev/null -X POST "$CONSUMER_API/api/campaigns/$COUPON_ID/start"

issue_all() {   # 모든 회원이 요청 ID $1 로 요청하고, 통과한(202) 요청 수를 출력
  seq 1 "$USERS" | xargs -P 32 -I{} curl -s -o /dev/null -w '%{http_code}\n' -X POST -H 'Content-Type: application/json' \
    -d "{\"userId\":\"user-{}\",\"requestId\":\"$1\"}" "$COUPON_API/api/coupons/$COUPON_ID/issue" | grep -c 202 || true
}
lose_redis() { $REDIS_CLI DEL "coupon:{$COUPON_ID}:count" "coupon:{$COUPON_ID}:slots" "coupon:{$COUPON_ID}:pending" >/dev/null </dev/null; }

echo ">> coupon $COUPON_ID: 회원 $USERS 명이 한 장씩 요청합니다"
issue_all r1 >/dev/null
wait_consumer
before=$(counts)
events > "$work/events"
published=$(wc -l < "$work/events" | tr -d ' ')

echo ">> 이벤트 $published 건을 $COPIES 번씩 다시 넣습니다"
for _ in $(seq 1 "$COPIES"); do cat "$work/events"; done > "$work/again"
produce < "$work/again"
sleep 1
wait_consumer
after=$(counts)
total=$(events | wc -l | tr -d ' ')

echo ">> RedisDataLoss: 이 쿠폰의 Redis 키를 지우고 모두 새 요청을 보냅니다. 1번 자리를 다시 받습니다"
lose_redis
second=$(issue_all r2)
wait_consumer
after_second=$(counts)
echo ">> 한 번 더 지우고 세 번째 요청을 보냅니다. Redis 는 통과시키지만 회원별 한도를 넘습니다"
lose_redis
third=$(issue_all r3)
wait_consumer
after_third=$(counts)

fail=0
check() { if eval "$2"; then echo "   OK   $1"; else echo "   FAIL $1"; fail=1; fi; }
issued_before=$(json dbCount <<<"$before"); issued=$(json dbCount <<<"$after"); quantity=$(json campaignIssued <<<"$after")
expected=$((published * (COPIES + 1)))
issued2=$(json dbCount <<<"$after_second"); issued3=$(json dbCount <<<"$after_third"); quantity3=$(json campaignIssued <<<"$after_third")
check "모두 발급됨             ($issued_before/$USERS 장)"                          "[[ $issued_before -eq $USERS && $published -ge $USERS ]]"
check "중복 메시지가 소비됨     (토픽의 메시지 $total 건, 지연 0)"                   "[[ $total -ge $expected ]]"
check "OneIssuePerRequest     (중복 소비 뒤에도 쿠폰 $issued 장)"                     "[[ $issued -eq $USERS ]]"
check "QuantityMatchesCoupons (차감 수량 $quantity = 쿠폰 수 $issued)"                "[[ $quantity -eq $issued ]]"
check "RejectedOnlyAtLimit    (유실 뒤 새 요청 $second 건 통과, 쿠폰 $issued2 장 = 회원당 2장)" "[[ $second -eq $USERS && $issued2 -eq $((USERS * 2)) ]]"
check "MemberLimit            (세 번째 요청 $third 건 통과, 쿠폰 $issued3 장 그대로)"  "[[ $third -eq $USERS && $issued3 -eq $((USERS * 2)) && $quantity3 -eq $issued3 ]]"
exit $fail
