#!/usr/bin/env bash
# 계속 요청하는 동안 캠페인을 중지, 재개, 종료하고 명세 R07 의 성질을 확인한다.
#
#   NoReservationAfterStop    중지·종료가 성공으로 응답한 뒤 보낸 새 요청은 하나도 발급되지 않음
#   IssuedReservedBeforeStop  발급된 쿠폰 수 = 멈추기 전에 발급받은 요청 수
#   NoFalseRejection          멈추기 전에 발급받은 요청은 멈춘 뒤 재시도해도 원래 결과를 받음
#   EndedIsFinal              종료한 캠페인은 재개되지 않음
#
# 준비는 verify-no-over-issuance.sh 와 같다. coupon-api 를 여러 대 띄웠으면 COUPON_APIS 에 모두 적는다.
#   COUPON_APIS="http://localhost:8080 http://localhost:8083" ./scripts/verify-campaign-state.sh
set -euo pipefail

COUPON_APIS=${COUPON_APIS:-http://localhost:8080}
CONSUMER_API=${CONSUMER_API:-http://localhost:8082}
WORKERS=${WORKERS:-16}         # 동시에 요청하는 수. 회원 user-1 .. user-1000 을 쓴다
COUPON_ID=${COUPON_ID:-$(date +%s)}
export COUPON_APIS CONSUMER_API WORKERS COUPON_ID

python3 - <<'PY'
import json, os, sys, threading, time, urllib.error, urllib.request
from collections import Counter

apis, consumer = os.environ["COUPON_APIS"].split(), os.environ["CONSUMER_API"]
coupon, workers = os.environ["COUPON_ID"], int(os.environ["WORKERS"])

def call(method, url, body=None):
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(url, data, {"Content-Type": "application/json"}, method=method)
    try:
        with urllib.request.urlopen(request, timeout=30) as r:
            return r.status, json.load(r)
    except urllib.error.HTTPError as e:
        return e.code, json.load(e)

def issue(api, user, request_id):
    return call("POST", f"{api}/api/coupons/{coupon}/issue", {"userId": user, "requestId": request_id})[1].get("result")

def change(action):
    sent = time.time()
    status, _ = call("POST", f"{consumer}/api/campaigns/{coupon}/{action}")
    return status, sent, time.time()

def db_count():
    return call("GET", f"{consumer}/api/issued-coupons/{coupon}/count")[1]["dbCount"]

status, _ = call("POST", f"{consumer}/api/campaigns",
                 {"couponId": int(coupon), "name": "state", "totalLimit": 1000000, "perMemberLimit": 100})
assert status == 201, f"캠페인을 만들지 못했습니다: {status}"
change("start")

print(f">> coupon {coupon}: coupon-api {len(apis)}대에 동시 요청 {workers}개를 보내며 중지 -> 재개 -> 종료합니다")
log, lock, done = [], threading.Lock(), threading.Event()

def worker(w):
    n = 0
    while not done.is_set():
        user, request_id = f"user-{(n * workers + w) % 1000 + 1}", f"w{w}-{n}"
        sent = time.time()
        result = issue(apis[(n + w) % len(apis)], user, request_id)
        with lock:
            log.append((sent, time.time(), user, request_id, result))
        n += 1
        time.sleep(0.02)

threads = [threading.Thread(target=worker, args=(w,)) for w in range(workers)]
[t.start() for t in threads]
time.sleep(2)
pause = change("pause")
time.sleep(1)
resume = change("resume")
time.sleep(4)
end = change("end")
time.sleep(1)
done.set()
[t.join() for t in threads]

issued = [r for r in log if r[4] == "ISSUED"]
paused = [r for r in log if r[0] > pause[2] and r[1] < resume[1]]
resumed = [r for r in log if r[0] > resume[2] + 2.5 and r[1] < end[1]]
ended = [r for r in log if r[0] > end[2]]
print(f">> 응답: {dict(Counter(r[4] for r in log))}")
print(f">> 중지 응답까지 {pause[2] - pause[1]:.1f}초, 종료 응답까지 {end[2] - end[1]:.1f}초")

for _ in range(60):
    if db_count() >= len(issued):
        break
    time.sleep(1)
retries = Counter(issue(apis[i % len(apis)], r[2], r[3]) for i, r in enumerate(issued[:200]))
time.sleep(2)
db = db_count()

failed = False
def check(name, ok):
    global failed
    failed |= not ok
    print(f"   {'OK  ' if ok else 'FAIL'} {name}")

check("중지, 재개, 종료가 모두 성공", [pause[0], resume[0], end[0]] == [200] * 3)
check(f"NoReservationAfterStop   (중지된 동안 {len(paused)}건은 모두 PAUSED)", paused and all(r[4] == "PAUSED" for r in paused))
check(f"재개한 뒤 {len(resumed)}건은 모두 ISSUED", resumed and all(r[4] == "ISSUED" for r in resumed))
check(f"NoReservationAfterStop   (종료한 뒤 {len(ended)}건은 모두 ENDED)", ended and all(r[4] == "ENDED" for r in ended))
check(f"NoFalseRejection         (종료한 뒤 재시도 {sum(retries.values())}건은 모두 ISSUED)", set(retries) == {"ISSUED"})
check(f"IssuedReservedBeforeStop (dbCount {db} = 발급된 요청 {len(issued)}건)", db == len(issued))
check("EndedIsFinal             (종료한 캠페인의 재개는 409)", change("resume")[0] == 409)
sys.exit(failed)
PY
