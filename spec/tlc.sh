#!/usr/bin/env bash
# CouponIssuance.tla 를 TLC 로 모델 검사한다.
#
#   ./tlc.sh            모든 모델 실행 후 기대 결과와 비교 (안전 설계 = 통과, 반례 설계 = 위반 발견)
#   ./tlc.sh safe       CouponIssuance.cfg                       (1만 장 경계, 통과해야 함)
#   ./tlc.sh fromzero   CouponIssuance_FromZero.cfg              (0 -> 매진 전 구간, 통과해야 함)
#   ./tlc.sh naive      CouponIssuance_NaiveRedis.cfg            (반례가 나와야 함)
#   ./tlc.sh nonidem    CouponIssuance_NonIdempotentConsumer.cfg (반례가 나와야 함)
#   ./tlc.sh ambiguous  CouponIssuance_CompensateOnAmbiguous.cfg (반례가 나와야 함)
#   ./tlc.sh loss       CouponIssuance_RedisDataLoss.cfg         (Redis 유실 + DB 방어선, 통과해야 함)
#   ./tlc.sh lossnoguard CouponIssuance_RedisDataLossNoDbGuard.cfg (Redis 유실, DB 방어선 없음, 반례가 나와야 함)
#
# 필요: Java 11+. tla2tools.jar 가 없으면 tlaplus 공식 GitHub 릴리스에서 받아 .tools/ 에 둔다.
# TLA2TOOLS 환경 변수로 다른 jar 경로를 지정할 수 있다.
set -euo pipefail

cd "$(dirname "$0")"

SPEC=CouponIssuance
JAR="${TLA2TOOLS:-.tools/tla2tools.jar}"
JAR_URL="https://github.com/tlaplus/tlaplus/releases/latest/download/tla2tools.jar"
WORKERS="${TLC_WORKERS:-auto}"

if [[ ! -f "$JAR" ]]; then
  echo ">> tla2tools.jar 가 없어 내려받습니다: $JAR_URL"
  mkdir -p "$(dirname "$JAR")"
  curl -fsSL -o "$JAR" "$JAR_URL"
fi

# run <cfg> <expect: pass|violation>
run() {
  local cfg=$1 expect=$2 log rc
  log=".tools/$(basename "$cfg" .cfg).log"
  mkdir -p .tools
  echo
  echo "=================================================================="
  echo ">> $cfg   (기대: $expect)"
  echo "=================================================================="
  set +e
  java -XX:+UseParallelGC -cp "$JAR" tlc2.TLC \
       -workers "$WORKERS" -deadlock -cleanup \
       -metadir ".tools/states/$(basename "$cfg" .cfg)" \
       -config "$cfg" "$SPEC.tla" 2>&1 | tee "$log"
  rc=${PIPESTATUS[0]}
  set -e

  if [[ $expect == pass ]]; then
    if [[ $rc -eq 0 ]] && grep -q "No error has been found" "$log"; then
      echo ">> OK: $cfg 모든 불변식 통과"; return 0
    fi
    echo ">> FAIL: $cfg 에서 통과를 기대했지만 오류가 발생 (exit $rc)"; return 1
  else
    if grep -q "is violated" "$log"; then
      echo ">> OK: $cfg 에서 기대한 반례(초과 발급)를 찾음"; return 0
    fi
    echo ">> FAIL: $cfg 에서 반례를 기대했지만 찾지 못함 (exit $rc)"; return 1
  fi
}

case "${1:-all}" in
  safe)     run "$SPEC.cfg" pass ;;
  fromzero) run "${SPEC}_FromZero.cfg" pass ;;
  naive)    run "${SPEC}_NaiveRedis.cfg" violation ;;
  nonidem)  run "${SPEC}_NonIdempotentConsumer.cfg" violation ;;
  ambiguous) run "${SPEC}_CompensateOnAmbiguous.cfg" violation ;;
  loss)     run "${SPEC}_RedisDataLoss.cfg" pass ;;
  lossnoguard) run "${SPEC}_RedisDataLossNoDbGuard.cfg" violation ;;
  all)
    failed=0
    run "$SPEC.cfg"                            pass      || failed=1
    run "${SPEC}_FromZero.cfg"                 pass      || failed=1
    run "${SPEC}_NaiveRedis.cfg"               violation || failed=1
    run "${SPEC}_NonIdempotentConsumer.cfg"    violation || failed=1
    run "${SPEC}_CompensateOnAmbiguous.cfg"    violation || failed=1
    run "${SPEC}_RedisDataLoss.cfg"            pass      || failed=1
    run "${SPEC}_RedisDataLossNoDbGuard.cfg"   violation || failed=1
    echo
    if [[ $failed -eq 0 ]]; then echo ">> 전체 결과: 기대와 일치"; else echo ">> 전체 결과: 불일치 있음"; fi
    exit $failed ;;
  *) echo "usage: $0 [all|safe|fromzero|naive|nonidem|ambiguous|loss|lossnoguard]"; exit 2 ;;
esac
