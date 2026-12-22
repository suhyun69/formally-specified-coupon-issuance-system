#!/usr/bin/env bash
# 대상 등급이 정해진 캠페인에 대상인 회원과 아닌 회원이 섞여 동시에 요청하고, 명세 R05 의 성질을 확인한다.
#
#   OnlyEligibleIssued    대상 등급이 아닌 회원에게는 발급되지 않음
#   OnlyEligibleReserved  대상이 아닌 요청은 자리도 차지하지 않음 (대상 회원이 모두 받음)
#   NoFalseRejection      대상일 때 발급받은 요청은 등급이 바뀐 뒤 재시도해도 원래 결과를 받음
#
# 준비는 verify-no-over-issuance.sh 와 같다. 회원 user-1 .. user-N 의 등급을 바꾸고, 끝나면 BASIC 으로 되돌린다.
set -euo pipefail

COUPON_API=${COUPON_API:-http://localhost:8080}
MEMBER_API=${MEMBER_API:-http://localhost:8081}
CONSUMER_API=${CONSUMER_API:-http://localhost:8082}
USERS=${USERS:-400}            # 홀수 번호는 VIP, 짝수 번호는 BASIC
PARALLEL=${PARALLEL:-32}
COUPON_ID=${COUPON_ID:-$(date +%s)}
VIPS=$(( (USERS + 1) / 2 ))
J='Content-Type: application/json'
export COUPON_API MEMBER_API CONSUMER_API COUPON_ID J

grade() { curl -fsS -o /dev/null -X PUT -H "$J" -d "{\"grade\":\"$2\"}" "$MEMBER_API/api/members/user-$1/grade"; }
issue() {
  curl -s -X POST -H "$J" -d "{\"userId\":\"user-$1\",\"requestId\":\"$2\"}" "$COUPON_API/api/coupons/$COUPON_ID/issue" \
    | python3 -c "import json,sys; print($1 % 2, json.load(sys.stdin)['result'])"
}
issued() { curl -fsS "$CONSUMER_API/api/issued-coupons/$COUPON_ID/members/user-$1/count" | grep -q '"issued":1[,}]' && echo $(( $1 % 2 )) || true; }
db_count() { curl -fsS "$CONSUMER_API/api/issued-coupons/$COUPON_ID/count" | python3 -c "import json,sys; print(json.load(sys.stdin)['dbCount'])"; }
export -f grade issue issued
each() { xargs -P "$PARALLEL" -I{} bash -c "$1"; }

work=$(mktemp -d)
trap 'seq 1 2 "$USERS" | each "grade {} BASIC" || true; rm -rf "$work"' EXIT

seq 1 2 "$USERS" | each "grade {} VIP"
# 총 한도를 대상 회원 수에 딱 맞춘다. 대상이 아닌 회원이 한 자리라도 차지하면 대상 회원이 못 받는다.
curl -fsS -o /dev/null -X POST -H "$J" "$CONSUMER_API/api/campaigns" \
  -d "{\"couponId\":$COUPON_ID,\"name\":\"vip\",\"totalLimit\":$VIPS,\"perMemberLimit\":1,\"eligibleGrades\":[\"VIP\"]}"
curl -fsS -o /dev/null -X POST "$CONSUMER_API/api/campaigns/$COUPON_ID/start"
change=$(curl -s -o /dev/null -w '%{http_code}' -X PUT -H "$J" -d '{"eligibleGrades":["BASIC"]}' "$CONSUMER_API/api/campaigns/$COUPON_ID/eligible-grades")

echo ">> coupon $COUPON_ID: VIP 전용, 한도 $VIPS. 회원 $USERS 명(VIP $VIPS 명)이 동시에 요청합니다"
seq 1 "$USERS" | each "issue {} r1" > "$work/first"
for _ in $(seq 1 60); do [[ $(db_count) -ge $VIPS ]] && break; sleep 1; done

echo ">> 모든 VIP 를 BASIC 으로 바꾼 뒤 같은 요청 ID 와 새 요청 ID 로 다시 요청합니다"
seq 1 2 "$USERS" | each "grade {} BASIC"
seq 1 2 "$USERS" | each "issue {} r1" > "$work/retry"
seq 1 2 "$USERS" | each "issue {} r2" > "$work/new"
sleep 2
seq 1 "$USERS" | each "issued {}" > "$work/issued"

count() { grep -cx "$2" "$work/$1" || true; }
vip_ok=$(count first '1 ISSUED'); basic_no=$(count first '0 NOT_ELIGIBLE')
retry_ok=$(count retry '1 ISSUED'); new_no=$(count new '1 NOT_ELIGIBLE')
vip_db=$(count issued 1); basic_db=$(count issued 0)

fail=0
check() { if eval "$2"; then echo "   OK   $1"; else echo "   FAIL $1"; fail=1; fi; }
check "OnlyEligibleIssued   (대상이 아닌 회원에게 발급된 쿠폰 $basic_db 장)"         "[[ $basic_db -eq 0 && $basic_no -eq $((USERS - VIPS)) ]]"
check "OnlyEligibleReserved (대상 회원 $vip_db/$VIPS 명이 모두 받음)"               "[[ $vip_db -eq $VIPS && $vip_ok -eq $VIPS ]]"
check "NoFalseRejection     (등급이 바뀐 뒤의 재시도 $retry_ok/$VIPS 건이 ISSUED)"  "[[ $retry_ok -eq $VIPS ]]"
check "등급이 바뀐 뒤의 새 요청은 거절됨 ($new_no/$VIPS)"                            "[[ $new_no -eq $VIPS ]]"
check "발급 수가 늘지 않음 (dbCount $(db_count) = $VIPS)"                           "[[ $(db_count) -eq $VIPS ]]"
check "시작한 뒤 대상 등급 변경은 거절됨 (409)"                                      "[[ $change -eq 409 ]]"
exit $fail
