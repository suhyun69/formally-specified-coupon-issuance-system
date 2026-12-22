#!/usr/bin/env bash
# 발급 기간이 몇 초인 캠페인을 만들어 시작 전부터 종료 뒤까지 계속 요청하고, 명세 R06 의 성질을 확인한다.
#
#   NewReservationInPeriod  종료 시각이 지난 뒤 보낸 새 요청과 시작 시각 전에 끝난 새 요청은 하나도 발급되지 않음
#   IssuedReservedInPeriod  발급된 쿠폰은 모두 기간 안에 받은 요청의 것
#   NoFalseRejection        기간 안에 발급받은 요청은 종료 뒤 재시도해도 원래 결과를 받음
#
# 준비는 verify-no-over-issuance.sh 와 같다. 이 스크립트와 Redis 의 시계가 SKEW_MS 넘게 차이 나면 안 된다
# (로컬에서는 같은 시계다). 판정은 Redis 시계로 하므로 coupon-api 의 시계는 상관없다.
set -euo pipefail

COUPON_API=${COUPON_API:-http://localhost:8080}
CONSUMER_API=${CONSUMER_API:-http://localhost:8082}
WORKERS=${WORKERS:-16}         # 동시에 요청하는 수. 회원 user-1 .. user-1000 을 쓴다
SKEW_MS=${SKEW_MS:-50}
COUPON_ID=${COUPON_ID:-$(date +%s)}
export COUPON_API CONSUMER_API WORKERS SKEW_MS COUPON_ID

python3 - <<'PY'
import json, os, sys, threading, time, urllib.error, urllib.request
from collections import Counter
from datetime import datetime, timezone

api, consumer = os.environ["COUPON_API"], os.environ["CONSUMER_API"]
coupon, workers, skew = os.environ["COUPON_ID"], int(os.environ["WORKERS"]), int(os.environ["SKEW_MS"]) / 1000

def call(method, url, body=None):
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(url, data, {"Content-Type": "application/json"}, method=method)
    try:
        with urllib.request.urlopen(request, timeout=30) as r:
            return r.status, json.load(r)
    except urllib.error.HTTPError as e:
        return e.code, json.load(e)

def iso(t):
    return datetime.fromtimestamp(t, timezone.utc).isoformat(timespec="milliseconds")

def issue(user, request_id):
    return call("POST", f"{api}/api/coupons/{coupon}/issue", {"userId": user, "requestId": request_id})[1].get("result")

def db_count():
    return call("GET", f"{consumer}/api/issued-coupons/{coupon}/count")[1]["dbCount"]

opens = round(time.time() + 3, 3)
closes = opens + 4
status, _ = call("POST", f"{consumer}/api/campaigns", {"couponId": int(coupon), "name": "period", "totalLimit": 1000000,
    "perMemberLimit": 100, "period": {"opensAt": iso(opens), "closesAt": iso(closes)}})
assert status == 201, f"캠페인을 만들지 못했습니다: {status}"
call("POST", f"{consumer}/api/campaigns/{coupon}/start")
change, _ = call("PUT", f"{consumer}/api/campaigns/{coupon}/period", {})

print(f">> coupon {coupon}: 발급 기간 {iso(opens)} ~ {iso(closes)}, 동시 요청 {workers}개")
log, lock = [], threading.Lock()

def worker(w):
    n = 0
    while time.time() < closes + 2:
        user, request_id = f"user-{(n * workers + w) % 1000 + 1}", f"w{w}-{n}"
        sent = time.time()
        result = issue(user, request_id)
        with lock:
            log.append((sent, time.time(), user, request_id, result))
        n += 1
        time.sleep(0.02)

threads = [threading.Thread(target=worker, args=(w,)) for w in range(workers)]
[t.start() for t in threads]
[t.join() for t in threads]

issued = [r for r in log if r[4] == "ISSUED"]
before = [r for r in log if r[1] < opens - skew]
after = [r for r in log if r[0] >= closes + skew]
inside = [r for r in log if r[0] >= opens + skew and r[1] < closes - skew]
print(f">> 응답: {dict(Counter(r[4] for r in log))}")

for _ in range(60):
    if db_count() >= len(issued):
        break
    time.sleep(1)
retries = Counter(issue(user, request_id) for _, _, user, request_id, _ in issued[:200])
time.sleep(2)
db = db_count()

failed = False
def check(name, ok):
    global failed
    failed |= not ok
    print(f"   {'OK  ' if ok else 'FAIL'} {name}")

check(f"NewReservationInPeriod (시작 전 {len(before)}건은 모두 NOT_OPEN)", before and all(r[4] == "NOT_OPEN" for r in before))
check(f"NewReservationInPeriod (종료 뒤 {len(after)}건은 모두 CLOSED)", after and all(r[4] == "CLOSED" for r in after))
check(f"기간 안의 요청 {len(inside)}건은 모두 ISSUED", inside and all(r[4] == "ISSUED" for r in inside))
check(f"NoFalseRejection       (종료 뒤 재시도 {sum(retries.values())}건은 모두 ISSUED)", set(retries) == {"ISSUED"})
check(f"IssuedReservedInPeriod (dbCount {db} = 기간 안에 발급된 {len(issued)}건)", db == len(issued))
check("시작한 캠페인의 기간 변경은 거절됨 (409)", change == 409)
sys.exit(failed)
PY
