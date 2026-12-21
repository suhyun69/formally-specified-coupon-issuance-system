#!/usr/bin/env bash
# 실행 중인 시스템에 한도보다 많은 회원의 발급 요청을 동시에 보내고, 명세의 불변식을 확인한다.
#
#   NoOverIssuance      dbCount    <= Limit
#   RedisNoOverReserve  redisCount <= Limit
#   RedisConsistent     redisCount  = Cardinality(redisUsers)
#   (중복 요청)          이미 선점한 회원의 재요청은 모두 DUPLICATE
#
# 준비: docker compose up -d
#       ./gradlew :member-api:bootRun --args='--member.seed.count=10500'
#       ./gradlew :coupon-api:bootRun
#       ./gradlew :coupon-consumer:bootRun
set -euo pipefail

COUPON_API=${COUPON_API:-http://localhost:8080}
CONSUMER_API=${CONSUMER_API:-http://localhost:8082}
USERS=${USERS:-10500}          # user-1 .. user-N (member-api 의 member.seed.count 이하)
DUPLICATES=${DUPLICATES:-500}  # 같은 회원이 한 번 더 요청하는 수
PARALLEL=${PARALLEL:-64}
COUPON_ID=${COUPON_ID:-$(date +%s)}

json() { python3 -c "import json,sys; print(json.load(sys.stdin)$1)"; }

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

limit=$(curl -fsS "$COUPON_API/api/coupons/$COUPON_ID/reservation" | json '["limit"]')
echo ">> coupon $COUPON_ID, Limit = $limit, 회원 $USERS 명이 동시에 요청 (병렬 $PARALLEL)"

issue() {
  seq 1 "$1" | xargs -P "$PARALLEL" -I{} curl -s -o /dev/null -w '%{http_code}\n' \
    -X POST -H 'Content-Type: application/json' -d '{"userId":"user-{}"}' \
    "$COUPON_API/api/coupons/$COUPON_ID/issue"
}

issue "$USERS" > "$work/first"
issue "$DUPLICATES" > "$work/dup"

accepted=$(grep -c '^202$' "$work/first" || true)
rejected=$(grep -c '^409$' "$work/first" || true)
other=$(grep -vcE '^(202|409)$' "$work/first" || true)
dup_accepted=$(grep -c '^202$' "$work/dup" || true)
echo ">> 1차 요청: 202=$accepted 409=$rejected 기타=$other"
echo ">> 중복 요청: 202=$dup_accepted (0 이어야 함)"

echo ">> 컨슈머가 따라잡기를 기다립니다"
prev=-1
for _ in $(seq 1 120); do
  db=$(curl -fsS "$CONSUMER_API/api/issued-coupons/$COUPON_ID/count" | json '["dbCount"]')
  [[ "$db" == "$prev" && "$db" -ge "$accepted" ]] && break
  prev=$db
  sleep 1
done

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
check "IssuedOnlyIfReserved(dbCount <= redisCount)"                    "[[ $db -le $redis_count ]]"
check "중복 요청은 발급되지 않음"                                          "[[ $dup_accepted -eq 0 ]]"
if (( USERS >= limit )); then
  check "한도까지는 모두 발급 (dbCount = Limit)"                          "[[ $db -eq $limit ]]"
fi
exit $fail
