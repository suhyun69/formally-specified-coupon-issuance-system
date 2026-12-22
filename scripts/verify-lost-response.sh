#!/usr/bin/env bash
# 발급 요청을 보내고 응답을 읽지 않은 채 연결을 끊은 뒤, 같은 요청 ID 로 재시도해 명세 R08 의 성질을 확인한다.
#
#   ExistingResultReturned  이미 발급된 요청의 재시도는 Kafka 가 멈췄거나 Redis 가 기록을 잃었어도 ISSUED
#   IssuedAnswerTrue        발급된 적 없는 새 요청은 원래대로 거절됨
#   OneIssuePerRequest      재시도해도 쿠폰 수가 늘지 않음
#
# 준비는 verify-no-over-issuance.sh 와 같다. coupon-api 의 기본 설정으로는 Kafka 를 멈춘 재시도가 36초쯤 걸린다.
# 빨리 보려면 coupon-api 를 --coupon.publish.ack-timeout=2s 로 띄운다.
#
# 주의: Kafka 컨테이너를 잠시 멈추고 이 쿠폰의 Redis 키를 지운다. 다른 작업이 쓰는 Kafka 에는 실행하지 않는다.
set -euo pipefail

export COUPON_API=${COUPON_API:-http://localhost:8080}
export CONSUMER_API=${CONSUMER_API:-http://localhost:8082}
export USERS=${USERS:-50}      # user-1 .. user-N 이 한 장씩 요청
export COUPON_ID=${COUPON_ID:-$(date +%s)}
export REDIS_CLI=${REDIS_CLI:-docker compose exec -T redis redis-cli}
export KAFKA_PAUSE=${KAFKA_PAUSE:-docker compose pause kafka}
export KAFKA_UNPAUSE=${KAFKA_UNPAUSE:-docker compose unpause kafka}

python3 - <<'PY'
import json, os, shlex, socket, subprocess, sys, time, urllib.error, urllib.parse, urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

api, consumer = os.environ["COUPON_API"], os.environ["CONSUMER_API"]
coupon, users = os.environ["COUPON_ID"], int(os.environ["USERS"])
run = lambda name, *args: subprocess.run(shlex.split(os.environ[name]) + list(args), check=True,
                                         stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

def call(method, url, body=None):
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(url, data, {"Content-Type": "application/json"}, method=method)
    try:
        with urllib.request.urlopen(request, timeout=90) as r:
            return r.status, json.load(r)
    except urllib.error.HTTPError as e:
        return e.code, json.load(e)

def issue(user, request_id):
    status, body = call("POST", f"{api}/api/coupons/{coupon}/issue", {"userId": user, "requestId": request_id})
    return body.get("result") or str(status)

def issue_and_drop(user):
    """요청을 보내고 응답을 읽지 않은 채 연결을 끊는다."""
    url = urllib.parse.urlsplit(api)
    body = json.dumps({"userId": user, "requestId": "r1"})
    with socket.create_connection((url.hostname, url.port or 80)) as s:
        s.sendall((f"POST /api/coupons/{coupon}/issue HTTP/1.1\r\nHost: {url.netloc}\r\n"
                   f"Content-Type: application/json\r\nContent-Length: {len(body)}\r\n\r\n{body}").encode())

def db_count():
    return call("GET", f"{consumer}/api/issued-coupons/{coupon}/count")[1]["dbCount"]

def retry_all():
    with ThreadPoolExecutor(users) as pool:
        return Counter(pool.map(lambda u: issue(u, "r1"), members))

members = [f"user-{i + 1}" for i in range(users)]
status, _ = call("POST", f"{consumer}/api/campaigns",
                 {"couponId": int(coupon), "name": "lost", "totalLimit": users * 2, "perMemberLimit": 1})
assert status == 201, f"캠페인을 만들지 못했습니다: {status}"
call("POST", f"{consumer}/api/campaigns/{coupon}/start")

print(f">> coupon {coupon}: 회원 {users}명이 요청하고 응답을 받지 못합니다")
with ThreadPoolExecutor(16) as pool:
    list(pool.map(issue_and_drop, members))
for _ in range(60):
    if db_count() == users:
        break
    time.sleep(0.5)
issued = db_count()

failed = False
def check(name, ok):
    global failed
    failed |= not ok
    print(f"   {'OK  ' if ok else 'FAIL'} {name}")

check(f"응답이 유실돼도 발급은 완료됨 ({issued}/{users}장)", issued == users)
result = retry_all()
check(f"ExistingResultReturned (정상일 때 재시도 {dict(result)})", set(result) == {"ISSUED"})

run("KAFKA_PAUSE")
try:
    result = retry_all()
finally:
    run("KAFKA_UNPAUSE")
check(f"ExistingResultReturned (Kafka 중단 중 재시도 {dict(result)})", set(result) == {"ISSUED"})

call("POST", f"{consumer}/api/campaigns/{coupon}/end")
run("REDIS_CLI", "DEL", *(f"coupon:{{{coupon}}}:{k}" for k in ("slots", "count", "pending")))
result = retry_all()
check(f"ExistingResultReturned (캠페인 종료 + Redis 유실 뒤 재시도 {dict(result)})", set(result) == {"ISSUED"})
new = issue("user-1", "r2")
check(f"IssuedAnswerTrue       (같은 회원의 새 요청은 {new})", new == "ENDED")
time.sleep(2)
db = db_count()
check(f"OneIssuePerRequest     (dbCount {db} = {users})", db == users)
sys.exit(failed)
PY
