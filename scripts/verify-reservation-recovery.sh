#!/usr/bin/env bash
# Kafka 를 잠시 멈춰 PUBLISH_PENDING 을 일으키고, 클라이언트가 재시도하지 않아도
# Redis 에만 남은 선점이 모두 쿠폰이 되는지 확인한다 (명세 R04.5 의 ReservationsSettle).
#
# 준비는 verify-no-over-issuance.sh 와 같다. coupon-api 의 기본 설정으로는 2분 남짓 걸린다
# (발행 포기까지 36초, 복구 대상이 되기까지 60초). 빨리 보려면 coupon-api 를 다음처럼 띄운다.
#   ./gradlew :coupon-api:bootRun --args='--coupon.publish.ack-timeout=2s --coupon.recovery.min-age=8s --coupon.recovery.interval=2s'
#
# 주의: Kafka 컨테이너를 멈추므로 다른 작업이 쓰는 Kafka 에는 실행하지 않는다.
set -euo pipefail

COUPON_API=${COUPON_API:-http://localhost:8080}
CONSUMER_API=${CONSUMER_API:-http://localhost:8082}
USERS=${USERS:-30}             # user-1 .. user-N 이 한 장씩 요청
COUPON_ID=${COUPON_ID:-$(date +%s)}
PAUSE_SECONDS=${PAUSE_SECONDS:-12}   # 응답을 모두 받은 뒤 더 멈춰 두는 시간. producer 의 delivery.timeout.ms(10초)보다 길게
KAFKA_PAUSE=${KAFKA_PAUSE:-docker compose pause kafka}
KAFKA_UNPAUSE=${KAFKA_UNPAUSE:-docker compose unpause kafka}

field() { python3 -c "import json,sys; print(json.load(sys.stdin)['$1'])"; }
reservation() { curl -fsS "$COUPON_API/api/coupons/$COUPON_ID/reservation" | field "$1"; }
db_count() { curl -fsS "$CONSUMER_API/api/issued-coupons/$COUPON_ID/count" | field dbCount; }
issue() {
  curl -s -X POST -H 'Content-Type: application/json' -d "{\"userId\":\"user-$1\",\"requestId\":\"r1\"}" \
    "$COUPON_API/api/coupons/$COUPON_ID/issue" | field result
}

curl -fsS -o /dev/null -X POST -H 'Content-Type: application/json' \
  -d "{\"couponId\":$COUPON_ID,\"name\":\"recovery\",\"totalLimit\":$USERS,\"perMemberLimit\":1}" "$CONSUMER_API/api/campaigns"
curl -fsS -o /dev/null -X POST "$CONSUMER_API/api/campaigns/$COUPON_ID/start"

work=$(mktemp -d)
trap '$KAFKA_UNPAUSE >/dev/null 2>&1 || true; rm -rf "$work"' EXIT

echo ">> coupon $COUPON_ID: Kafka 를 멈추고 회원 $USERS 명이 요청합니다"
$KAFKA_PAUSE >/dev/null 2>&1
for u in $(seq 1 "$USERS"); do issue "$u" >> "$work/results" & done
wait
sleep "$PAUSE_SECONDS"
pending_results=$(grep -c '^PUBLISH_PENDING$' "$work/results" || true)
pending_before=$(reservation redisPending)
db_before=$(db_count)
echo ">> PUBLISH_PENDING 응답 $pending_results 건, redisPending=$pending_before dbCount=$db_before"

echo ">> Kafka 를 다시 켜고, 재시도 없이 기다립니다"
$KAFKA_UNPAUSE >/dev/null 2>&1
for _ in $(seq 1 180); do
  [[ $(reservation redisPending) -eq 0 && $(db_count) -eq $USERS ]] && break
  sleep 1
done
pending_after=$(reservation redisPending)
db_after=$(db_count)
echo ">> redisPending=$pending_after dbCount=$db_after"

fail=0
check() { if eval "$2"; then echo "   OK   $1"; else echo "   FAIL $1"; fail=1; fi; }
check "모든 요청이 PUBLISH_PENDING ($pending_results/$USERS)"            "[[ $pending_results -eq $USERS ]]"
check "NoStrandedReservation (선점 $USERS 건이 모두 미확인 목록에 남음)"  "[[ $pending_before -eq $USERS ]]"
check "ReservationsSettle    (재시도 없이 $db_after/$USERS 장 발급)"      "[[ $db_after -eq $USERS && $pending_after -eq 0 ]]"
exit $fail
