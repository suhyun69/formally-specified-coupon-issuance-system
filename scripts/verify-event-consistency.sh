#!/usr/bin/env bash
# 발급 이벤트(coupon-issue-confirmed 토픽)와 실제 발급 내역(DB)을 대조해 명세 R10 의 성질을 확인한다.
# 중간에 Redis 키를 지워, 발급 요청은 나갔지만 DB 한도에서 거절되는 상황을 만든다.
#
#   EventHasCoupon         이벤트마다 DB 에 그 요청의 쿠폰이 있음
#   ConsistentWhenDrained  outbox 가 비면 이벤트 수(중복 제외) = 쿠폰 수
#   EveryCouponAnnounced   outbox 가 결국 비워짐
#
# 준비는 verify-no-over-issuance.sh 와 같다.
# 주의: 이 쿠폰의 Redis 키를 지우고, 토픽을 처음부터 읽는다. 운영 환경에는 실행하지 않는다.
#
# CHECK_ONLY=1 이면 요청을 보내지 않고 COUPON_ID 의 이벤트와 발급 내역만 대조한다. Redis 키도 지우지 않는다.
set -euo pipefail

COUPON_API=${COUPON_API:-http://localhost:8080}
CONSUMER_API=${CONSUMER_API:-http://localhost:8082}
USERS=${USERS:-300}            # 두 번에 나눠 이 수만큼씩 서로 다른 회원이 요청
TOTAL_LIMIT=${TOTAL_LIMIT:-400}
CHECK_ONLY=${CHECK_ONLY:-0}
if [[ "$CHECK_ONLY" == 1 ]]; then : "${COUPON_ID:?CHECK_ONLY 에는 COUPON_ID 가 필요합니다}"; fi
COUPON_ID=${COUPON_ID:-$(date +%s)}
KAFKA_EXEC=${KAFKA_EXEC:-docker compose exec -T kafka}
REDIS_CLI=${REDIS_CLI:-docker compose exec -T redis redis-cli}

BIN=/opt/kafka/bin
json() { python3 -c "import json,sys; print(json.load(sys.stdin)['$1'])"; }
counts() { curl -fsS "$CONSUMER_API/api/issued-coupons/$COUPON_ID/count"; }
lag() {
  $KAFKA_EXEC $BIN/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group coupon-consumer 2>/dev/null </dev/null \
    | awk '$2 == "coupon-issued" && $6 ~ /^[0-9]+$/ { lag += $6; n++ } END { print (n > 0 ? lag : -1) }'
}
events() {   # 토픽 $1 에서 이 쿠폰의 메시지
  $KAFKA_EXEC $BIN/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic "$1" --from-beginning \
    --timeout-ms 5000 2>/dev/null </dev/null | grep "\"couponId\":$COUPON_ID," || true
}
issue() {    # user-$1 .. user-$2 가 요청하고, 통과한(202) 수를 출력
  seq "$1" "$2" | xargs -P 32 -I{} curl -s -o /dev/null -w '%{http_code}\n' -X POST -H 'Content-Type: application/json' \
    -d '{"userId":"user-{}","requestId":"r1"}' "$COUPON_API/api/coupons/$COUPON_ID/issue" | grep -c 202 || true
}

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

if [[ "$CHECK_ONLY" != 1 ]]; then
  curl -fsS -o /dev/null -X POST -H 'Content-Type: application/json' \
    -d "{\"couponId\":$COUPON_ID,\"name\":\"events\",\"totalLimit\":$TOTAL_LIMIT,\"perMemberLimit\":1}" "$CONSUMER_API/api/campaigns"
  curl -fsS -o /dev/null -X POST "$CONSUMER_API/api/campaigns/$COUPON_ID/start"
  echo ">> coupon $COUPON_ID: 회원 $USERS 명이 요청합니다 (한도 $TOTAL_LIMIT 장)"
  first=$(issue 1 "$USERS")
  echo ">> RedisDataLoss: Redis 키를 지우고 다른 회원 $USERS 명이 요청합니다"
  $REDIS_CLI DEL "coupon:{$COUPON_ID}:count" "coupon:{$COUPON_ID}:slots" "coupon:{$COUPON_ID}:pending" >/dev/null </dev/null
  second=$(issue $((USERS + 1)) $((USERS * 2)))
  echo "   통과한 요청 $first + $second 건"
fi

echo ">> 컨슈머가 따라잡고 outbox 가 비기를 기다립니다"
drained=0
for _ in $(seq 1 60); do
  if [[ $(lag) == 0 && $(counts | json unpublishedEvents) == 0 ]]; then drained=1; break; fi
  sleep 1
done
db=$(counts | json dbCount)
events coupon-issue-confirmed > "$work/confirmed" & a=$!
events coupon-issued > "$work/requested" & b=$!
wait $a $b

CONSUMER_API=$CONSUMER_API COUPON_ID=$COUPON_ID python3 - "$work/confirmed" "$work/requested" "$db" "$drained" <<'PY'
import json, os, sys, urllib.parse, urllib.request
from concurrent.futures import ThreadPoolExecutor

confirmed, requested = ([json.loads(line) for line in open(path)] for path in sys.argv[1:3])
db, drained = int(sys.argv[3]), sys.argv[4] == "1"
base = f"{os.environ['CONSUMER_API']}/api/issued-coupons/{os.environ['COUPON_ID']}/issued?"

def issued(e):
    query = urllib.parse.urlencode({"memberId": e["userId"], "requestId": e["requestId"]})
    with urllib.request.urlopen(base + query, timeout=10) as r:
        return json.load(r)["issued"]

unique = {e["eventId"]: e for e in confirmed}
contents = {json.dumps(e, sort_keys=True) for e in confirmed}
with ThreadPoolExecutor(16) as pool:
    orphans = sum(not ok for ok in pool.map(issued, unique.values()))
requests = {(e["userId"], e["requestId"]) for e in requested}
print(f">> 발급 요청 {len(requests)} 건, 쿠폰 {db} 장, 발급 이벤트 {len(confirmed)} 건 (중복 {len(confirmed) - len(unique)} 건)")

failed = False
def check(name, ok):
    global failed
    failed |= not ok
    print(f"   {'OK  ' if ok else 'FAIL'} {name}")

check("EveryCouponAnnounced  (outbox 가 비워짐)", drained)
check(f"EventHasCoupon        (쿠폰 없는 이벤트 {orphans} 건)", orphans == 0)
check(f"ConsistentWhenDrained (이벤트 {len(unique)} 건 = 쿠폰 {db} 장)", len(unique) == db and db > 0)
check("같은 eventId 는 내용도 같음", len(contents) == len(unique))
sys.exit(failed)
PY
