#!/usr/bin/env bash
# R01_CouponIssuance.tla (총 발급 한도), R02_PerMemberLimit.tla (회원별 한도),
# R03_Idempotency.tla (멱등성), R04_Atomicity.tla (원자성),
# R04_5_ReservationRecovery.tla (선점 복구), R05_Eligibility.tla (발급 자격 검증),
# R06_IssuePeriod.tla (기간 검증), R07_CampaignState.tla (캠페인 상태 검증),
# R08_LostResponse.tla (응답 유실 복구), R09_DuplicateConsumption.tla (메시지 중복 처리), R10_EventConsistency.tla (이벤트 발행 정합성) 를 TLC 로 모델 검사한다.
#
#   ./tlc.sh            모든 모델 실행 후 기대 결과와 비교 (안전 설계 = 통과, 반례 설계 = 위반 발견)
#   ./tlc.sh r01        R01 모델만 모두 실행
#   ./tlc.sh r02        R02 모델만 모두 실행
#   ./tlc.sh r03        R03 모델만 모두 실행
#   ./tlc.sh r04        R04 모델만 모두 실행
#   ./tlc.sh r04.5      R04.5 모델만 모두 실행
#   ./tlc.sh r05        R05 모델만 모두 실행
#   ./tlc.sh r06        R06 모델만 모두 실행
#   ./tlc.sh r07        R07 모델만 모두 실행
#   ./tlc.sh r08        R08 모델만 모두 실행
#   ./tlc.sh r09        R09 모델만 모두 실행
#   ./tlc.sh r10        R10 모델만 모두 실행
#
# R01 총 발급 한도
#   ./tlc.sh safe       R01_CouponIssuance.cfg                       (1만 장 경계, 통과해야 함)
#   ./tlc.sh fromzero   R01_CouponIssuance_FromZero.cfg              (0 -> 매진 전 구간, 통과해야 함)
#   ./tlc.sh naive      R01_CouponIssuance_NaiveRedis.cfg            (반례가 나와야 함)
#   ./tlc.sh nonidem    R01_CouponIssuance_NonIdempotentConsumer.cfg (반례가 나와야 함)
#   ./tlc.sh ambiguous  R01_CouponIssuance_CompensateOnAmbiguous.cfg (반례가 나와야 함)
#   ./tlc.sh loss       R01_CouponIssuance_RedisDataLoss.cfg         (Redis 유실 + DB 방어선, 통과해야 함)
#   ./tlc.sh lossnoguard R01_CouponIssuance_RedisDataLossNoDbGuard.cfg (Redis 유실, DB 방어선 없음, 반례가 나와야 함)
#   ./tlc.sh multi      R01_CouponIssuance_Multi.cfg                 (회원당 2장, 두 한도를 함께 검사, 통과해야 함)
#   ./tlc.sh multiloss  R01_CouponIssuance_MultiRedisDataLoss.cfg    (회원당 2장 + Redis 유실, 통과해야 함)
#
# R02 회원별 한도
#   ./tlc.sh r02-safe        R02_PerMemberLimit.cfg                       (회원당 1장, 통과해야 함)
#   ./tlc.sh r02-multi       R02_PerMemberLimit_Multi.cfg                 (회원당 2장, 통과해야 함)
#   ./tlc.sh r02-loss        R02_PerMemberLimit_RedisDataLoss.cfg         (Redis 유실 + DB 방어선, 통과해야 함)
#   ./tlc.sh r02-naive       R02_PerMemberLimit_NaiveRedis.cfg            (반례가 나와야 함)
#   ./tlc.sh r02-nonidem     R02_PerMemberLimit_NonIdempotentConsumer.cfg (반례가 나와야 함)
#   ./tlc.sh r02-lossnoguard R02_PerMemberLimit_RedisDataLossNoDbGuard.cfg (반례가 나와야 함)
#
# R03 멱등성
#   ./tlc.sh r03-safe        R03_Idempotency.cfg                       (통과해야 함)
#   ./tlc.sh r03-concurrent  R03_Idempotency_Concurrent.cfg            (서버 3대 동시 재시도, 통과해야 함)
#   ./tlc.sh r03-loss        R03_Idempotency_RedisDataLoss.cfg         (Redis 유실 + DB 방어선, 통과해야 함)
#   ./tlc.sh r03-noid        R03_Idempotency_NoRequestId.cfg           (반례가 나와야 함)
#   ./tlc.sh r03-compensate  R03_Idempotency_CompensateReplayed.cfg    (반례가 나와야 함)
#   ./tlc.sh r03-lossnoguard R03_Idempotency_RedisDataLossNoDbGuard.cfg (반례가 나와야 함)
#
# R04 원자성
#   ./tlc.sh r04-safe           R04_Atomicity.cfg                      (통과해야 함)
#   ./tlc.sh r04-separate       R04_Atomicity_SeparateTransactions.cfg (반례가 나와야 함)
#   ./tlc.sh r04-commitonreject R04_Atomicity_CommitOnReject.cfg       (반례가 나와야 함)
#
# R04.5 선점 복구
#   ./tlc.sh r04.5-safe         R04_5_ReservationRecovery.cfg                     (진행성 포함, 통과해야 함)
#   ./tlc.sh r04.5-concurrent   R04_5_ReservationRecovery_Concurrent.cfg          (통과해야 함)
#   ./tlc.sh r04.5-loss         R04_5_ReservationRecovery_RedisDataLoss.cfg       (통과해야 함)
#   ./tlc.sh r04.5-norecovery   R04_5_ReservationRecovery_NoRecovery.cfg          (반례가 나와야 함)
#   ./tlc.sh r04.5-nomark       R04_5_ReservationRecovery_NoMark.cfg              (반례가 나와야 함)
#   ./tlc.sh r04.5-settlebefore R04_5_ReservationRecovery_SettleBeforePublish.cfg (반례가 나와야 함)
#
# R05 발급 자격 검증
#   ./tlc.sh r05-safe         R05_Eligibility.cfg               (통과해야 함)
#   ./tlc.sh r05-concurrent   R05_Eligibility_Concurrent.cfg    (서버 3대 동시 재시도, 통과해야 함)
#   ./tlc.sh r05-loss         R05_Eligibility_RedisDataLoss.cfg (통과해야 함)
#   ./tlc.sh r05-nocheck      R05_Eligibility_NoCheck.cfg       (반례가 나와야 함)
#   ./tlc.sh r05-rejectreplay R05_Eligibility_RejectReplay.cfg  (반례가 나와야 함)
#
# R06 기간 검증
#   ./tlc.sh r06-safe         R06_IssuePeriod.cfg                    (통과해야 함)
#   ./tlc.sh r06-concurrent   R06_IssuePeriod_Concurrent.cfg         (통과해야 함)
#   ./tlc.sh r06-loss         R06_IssuePeriod_RedisDataLoss.cfg      (통과해야 함)
#   ./tlc.sh r06-nocheck      R06_IssuePeriod_NoCheck.cfg            (반례가 나와야 함)
#   ./tlc.sh r06-checkbefore  R06_IssuePeriod_CheckBeforeReserve.cfg (반례가 나와야 함)
#   ./tlc.sh r06-rejectreplay R06_IssuePeriod_RejectReplay.cfg       (반례가 나와야 함)
#
# R07 캠페인 상태 검증
#   ./tlc.sh r07-safe         R07_CampaignState.cfg                  (통과해야 함)
#   ./tlc.sh r07-concurrent   R07_CampaignState_Concurrent.cfg       (통과해야 함)
#   ./tlc.sh r07-loss         R07_CampaignState_RedisDataLoss.cfg    (통과해야 함)
#   ./tlc.sh r07-cached       R07_CampaignState_CachedState.cfg      (반례가 나와야 함)
#   ./tlc.sh r07-readonce     R07_CampaignState_ReadOnce.cfg         (반례가 나와야 함)
#   ./tlc.sh r07-afterread    R07_CampaignState_LeaseAfterRead.cfg   (반례가 나와야 함)
#   ./tlc.sh r07-nowait       R07_CampaignState_NoWait.cfg           (반례가 나와야 함)
#   ./tlc.sh r07-rejectreplay R07_CampaignState_RejectReplay.cfg     (반례가 나와야 함)
#
# R08 응답 유실 복구
#   ./tlc.sh r08-safe         R08_LostResponse.cfg                   (통과해야 함)
#   ./tlc.sh r08-concurrent   R08_LostResponse_Concurrent.cfg        (통과해야 함)
#   ./tlc.sh r08-nolookup     R08_LostResponse_NoLookup.cfg          (반례가 나와야 함)
#   ./tlc.sh r08-nolookuploss R08_LostResponse_NoLookupDataLoss.cfg  (반례가 나와야 함)
#   ./tlc.sh r08-ignorefail   R08_LostResponse_IgnoreLookupFailure.cfg (반례가 나와야 함)
#   ./tlc.sh r08-byuser       R08_LostResponse_LookupByUser.cfg      (반례가 나와야 함)
#
# R09 메시지 중복 처리
#   ./tlc.sh r09-safe         R09_DuplicateConsumption.cfg                 (통과해야 함)
#   ./tlc.sh r09-limit        R09_DuplicateConsumption_Limit.cfg           (통과해야 함)
#   ./tlc.sh r09-checkinsert  R09_DuplicateConsumption_CheckThenInsert.cfg (반례가 나와야 함)
#   ./tlc.sh r09-memory       R09_DuplicateConsumption_Memory.cfg          (반례가 나와야 함)
#   ./tlc.sh r09-byoffset     R09_DuplicateConsumption_ByOffset.cfg        (반례가 나와야 함)
#   ./tlc.sh r09-slotdup      R09_DuplicateConsumption_SlotAsDuplicate.cfg (반례가 나와야 함)
#   ./tlc.sh r09-reject       R09_DuplicateConsumption_RejectConflict.cfg  (반례가 나와야 함)
#   ./tlc.sh r09-commitfirst  R09_DuplicateConsumption_CommitFirst.cfg     (반례가 나와야 함)
#
# R10 이벤트 발행 정합성
#   ./tlc.sh r10-safe         R10_EventConsistency.cfg                     (통과해야 함)
#   ./tlc.sh r10-concurrent   R10_EventConsistency_Concurrent.cfg          (통과해야 함)
#   ./tlc.sh r10-request      R10_EventConsistency_Request.cfg             (반례가 나와야 함)
#   ./tlc.sh r10-before       R10_EventConsistency_BeforeCommit.cfg        (반례가 나와야 함)
#   ./tlc.sh r10-after        R10_EventConsistency_AfterCommit.cfg         (반례가 나와야 함)
#   ./tlc.sh r10-removefirst  R10_EventConsistency_RemoveFirst.cfg         (반례가 나와야 함)
#
# 필요: Java 11+. tla2tools.jar 가 없으면 tlaplus 공식 GitHub 릴리스에서 받아 .tools/ 에 둔다.
# TLA2TOOLS 환경 변수로 다른 jar 경로를 지정할 수 있다.
set -euo pipefail

cd "$(dirname "$0")"

R01=R01_CouponIssuance
R02=R02_PerMemberLimit
R03=R03_Idempotency
R04=R04_Atomicity
R04_5=R04_5_ReservationRecovery
R05=R05_Eligibility
R06=R06_IssuePeriod
R07=R07_CampaignState
R08=R08_LostResponse
R09=R09_DuplicateConsumption
R10=R10_EventConsistency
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
  local cfg=$1 expect=$2 spec log rc
  case "$cfg" in
    "$R01"*) spec=$R01 ;;
    "$R02"*) spec=$R02 ;;
    "$R03"*) spec=$R03 ;;
    "$R04"*) spec=$R04 ;;
    "$R04_5"*) spec=$R04_5 ;;
    "$R05"*) spec=$R05 ;;
    "$R06"*) spec=$R06 ;;
    "$R07"*) spec=$R07 ;;
    "$R08"*) spec=$R08 ;;
    "$R09"*) spec=$R09 ;;
    "$R10"*) spec=$R10 ;;
  esac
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
       -config "$cfg" "$spec.tla" 2>&1 | tee "$log"
  rc=${PIPESTATUS[0]}
  set -e

  if [[ $expect == pass ]]; then
    if [[ $rc -eq 0 ]] && grep -q "No error has been found" "$log"; then
      echo ">> OK: $cfg 모든 불변식 통과"; return 0
    fi
    echo ">> FAIL: $cfg 에서 통과를 기대했지만 오류가 발생 (exit $rc)"; return 1
  else
    if grep -qE "(is|was) violated" "$log"; then
      echo ">> OK: $cfg 에서 기대한 반례를 찾음"; return 0
    fi
    echo ">> FAIL: $cfg 에서 반례를 기대했지만 찾지 못함 (exit $rc)"; return 1
  fi
}

run_r01() {
  local failed=0
  run "$R01.cfg"                            pass      || failed=1
  run "${R01}_FromZero.cfg"                 pass      || failed=1
  run "${R01}_Multi.cfg"                    pass      || failed=1
  run "${R01}_MultiRedisDataLoss.cfg"       pass      || failed=1
  run "${R01}_NaiveRedis.cfg"               violation || failed=1
  run "${R01}_NonIdempotentConsumer.cfg"    violation || failed=1
  run "${R01}_CompensateOnAmbiguous.cfg"    violation || failed=1
  run "${R01}_RedisDataLoss.cfg"            pass      || failed=1
  run "${R01}_RedisDataLossNoDbGuard.cfg"   violation || failed=1
  return $failed
}

run_r02() {
  local failed=0
  run "$R02.cfg"                            pass      || failed=1
  run "${R02}_Multi.cfg"                    pass      || failed=1
  run "${R02}_RedisDataLoss.cfg"            pass      || failed=1
  run "${R02}_NaiveRedis.cfg"               violation || failed=1
  run "${R02}_NonIdempotentConsumer.cfg"    violation || failed=1
  run "${R02}_RedisDataLossNoDbGuard.cfg"   violation || failed=1
  return $failed
}

run_r03() {
  local failed=0
  run "$R03.cfg"                            pass      || failed=1
  run "${R03}_Concurrent.cfg"               pass      || failed=1
  run "${R03}_RedisDataLoss.cfg"            pass      || failed=1
  run "${R03}_NoRequestId.cfg"              violation || failed=1
  run "${R03}_CompensateReplayed.cfg"       violation || failed=1
  run "${R03}_RedisDataLossNoDbGuard.cfg"   violation || failed=1
  return $failed
}

run_r04() {
  local failed=0
  run "$R04.cfg"                            pass      || failed=1
  run "${R04}_SeparateTransactions.cfg"     violation || failed=1
  run "${R04}_CommitOnReject.cfg"           violation || failed=1
  return $failed
}

run_r04_5() {
  local failed=0
  run "${R04_5}.cfg"                            pass      || failed=1
  run "${R04_5}_Concurrent.cfg"                 pass      || failed=1
  run "${R04_5}_RedisDataLoss.cfg"              pass      || failed=1
  run "${R04_5}_NoRecovery.cfg"                 violation || failed=1
  run "${R04_5}_NoMark.cfg"                     violation || failed=1
  run "${R04_5}_SettleBeforePublish.cfg"        violation || failed=1
  return $failed
}

run_r05() {
  local failed=0
  run "${R05}.cfg"                              pass      || failed=1
  run "${R05}_Concurrent.cfg"                   pass      || failed=1
  run "${R05}_RedisDataLoss.cfg"                pass      || failed=1
  run "${R05}_NoCheck.cfg"                      violation || failed=1
  run "${R05}_RejectReplay.cfg"                 violation || failed=1
  return $failed
}

run_r06() {
  local failed=0
  run "${R06}.cfg"                              pass      || failed=1
  run "${R06}_Concurrent.cfg"                   pass      || failed=1
  run "${R06}_RedisDataLoss.cfg"                pass      || failed=1
  run "${R06}_NoCheck.cfg"                      violation || failed=1
  run "${R06}_CheckBeforeReserve.cfg"           violation || failed=1
  run "${R06}_RejectReplay.cfg"                 violation || failed=1
  return $failed
}

run_r07() {
  local failed=0
  run "${R07}.cfg"                              pass      || failed=1
  run "${R07}_Concurrent.cfg"                   pass      || failed=1
  run "${R07}_RedisDataLoss.cfg"                pass      || failed=1
  run "${R07}_CachedState.cfg"                  violation || failed=1
  run "${R07}_ReadOnce.cfg"                     violation || failed=1
  run "${R07}_LeaseAfterRead.cfg"               violation || failed=1
  run "${R07}_NoWait.cfg"                       violation || failed=1
  run "${R07}_RejectReplay.cfg"                 violation || failed=1
  return $failed
}

run_r08() {
  local failed=0
  run "${R08}.cfg"                              pass      || failed=1
  run "${R08}_Concurrent.cfg"                   pass      || failed=1
  run "${R08}_NoLookup.cfg"                     violation || failed=1
  run "${R08}_NoLookupDataLoss.cfg"             violation || failed=1
  run "${R08}_IgnoreLookupFailure.cfg"          violation || failed=1
  run "${R08}_LookupByUser.cfg"                 violation || failed=1
  return $failed
}

run_r09() {
  local failed=0
  run "${R09}.cfg"                              pass      || failed=1
  run "${R09}_Limit.cfg"                        pass      || failed=1
  run "${R09}_CheckThenInsert.cfg"              violation || failed=1
  run "${R09}_Memory.cfg"                       violation || failed=1
  run "${R09}_ByOffset.cfg"                     violation || failed=1
  run "${R09}_SlotAsDuplicate.cfg"              violation || failed=1
  run "${R09}_RejectConflict.cfg"               violation || failed=1
  run "${R09}_CommitFirst.cfg"                  violation || failed=1
  return $failed
}

run_r10() {
  local failed=0
  run "${R10}.cfg"                              pass      || failed=1
  run "${R10}_Concurrent.cfg"                   pass      || failed=1
  run "${R10}_Request.cfg"                      violation || failed=1
  run "${R10}_BeforeCommit.cfg"                 violation || failed=1
  run "${R10}_AfterCommit.cfg"                  violation || failed=1
  run "${R10}_RemoveFirst.cfg"                  violation || failed=1
  return $failed
}

# summary <failed>: 결과를 출력하고 종료한다.
summary() {
  echo
  if [[ $1 -eq 0 ]]; then echo ">> 전체 결과: 기대와 일치"; else echo ">> 전체 결과: 불일치 있음"; fi
  exit "$1"
}

failed=0
case "${1:-all}" in
  safe)        run "$R01.cfg" pass ;;
  fromzero)    run "${R01}_FromZero.cfg" pass ;;
  naive)       run "${R01}_NaiveRedis.cfg" violation ;;
  nonidem)     run "${R01}_NonIdempotentConsumer.cfg" violation ;;
  ambiguous)   run "${R01}_CompensateOnAmbiguous.cfg" violation ;;
  loss)        run "${R01}_RedisDataLoss.cfg" pass ;;
  lossnoguard) run "${R01}_RedisDataLossNoDbGuard.cfg" violation ;;
  multi)       run "${R01}_Multi.cfg" pass ;;
  multiloss)   run "${R01}_MultiRedisDataLoss.cfg" pass ;;
  r02-safe)        run "$R02.cfg" pass ;;
  r02-multi)       run "${R02}_Multi.cfg" pass ;;
  r02-loss)        run "${R02}_RedisDataLoss.cfg" pass ;;
  r02-naive)       run "${R02}_NaiveRedis.cfg" violation ;;
  r02-nonidem)     run "${R02}_NonIdempotentConsumer.cfg" violation ;;
  r02-lossnoguard) run "${R02}_RedisDataLossNoDbGuard.cfg" violation ;;
  r03-safe)        run "$R03.cfg" pass ;;
  r03-concurrent)  run "${R03}_Concurrent.cfg" pass ;;
  r03-loss)        run "${R03}_RedisDataLoss.cfg" pass ;;
  r03-noid)        run "${R03}_NoRequestId.cfg" violation ;;
  r03-compensate)  run "${R03}_CompensateReplayed.cfg" violation ;;
  r03-lossnoguard) run "${R03}_RedisDataLossNoDbGuard.cfg" violation ;;
  r04-safe)           run "$R04.cfg" pass ;;
  r04-separate)       run "${R04}_SeparateTransactions.cfg" violation ;;
  r04-commitonreject) run "${R04}_CommitOnReject.cfg" violation ;;
  r04.5-safe)         run "${R04_5}.cfg" pass ;;
  r04.5-concurrent)   run "${R04_5}_Concurrent.cfg" pass ;;
  r04.5-loss)         run "${R04_5}_RedisDataLoss.cfg" pass ;;
  r04.5-norecovery)   run "${R04_5}_NoRecovery.cfg" violation ;;
  r04.5-nomark)       run "${R04_5}_NoMark.cfg" violation ;;
  r04.5-settlebefore) run "${R04_5}_SettleBeforePublish.cfg" violation ;;
  r05-safe)           run "${R05}.cfg" pass ;;
  r05-concurrent)     run "${R05}_Concurrent.cfg" pass ;;
  r05-loss)           run "${R05}_RedisDataLoss.cfg" pass ;;
  r05-nocheck)        run "${R05}_NoCheck.cfg" violation ;;
  r05-rejectreplay)   run "${R05}_RejectReplay.cfg" violation ;;
  r06-safe)           run "${R06}.cfg" pass ;;
  r06-concurrent)     run "${R06}_Concurrent.cfg" pass ;;
  r06-loss)           run "${R06}_RedisDataLoss.cfg" pass ;;
  r06-nocheck)        run "${R06}_NoCheck.cfg" violation ;;
  r06-checkbefore)    run "${R06}_CheckBeforeReserve.cfg" violation ;;
  r06-rejectreplay)   run "${R06}_RejectReplay.cfg" violation ;;
  r07-safe)           run "${R07}.cfg" pass ;;
  r07-concurrent)     run "${R07}_Concurrent.cfg" pass ;;
  r07-loss)           run "${R07}_RedisDataLoss.cfg" pass ;;
  r07-cached)         run "${R07}_CachedState.cfg" violation ;;
  r07-readonce)       run "${R07}_ReadOnce.cfg" violation ;;
  r07-afterread)      run "${R07}_LeaseAfterRead.cfg" violation ;;
  r07-nowait)         run "${R07}_NoWait.cfg" violation ;;
  r07-rejectreplay)   run "${R07}_RejectReplay.cfg" violation ;;
  r08-safe)           run "${R08}.cfg" pass ;;
  r08-concurrent)     run "${R08}_Concurrent.cfg" pass ;;
  r08-nolookup)       run "${R08}_NoLookup.cfg" violation ;;
  r08-nolookuploss)   run "${R08}_NoLookupDataLoss.cfg" violation ;;
  r08-ignorefail)     run "${R08}_IgnoreLookupFailure.cfg" violation ;;
  r08-byuser)         run "${R08}_LookupByUser.cfg" violation ;;
  r09-safe)           run "${R09}.cfg" pass ;;
  r09-limit)          run "${R09}_Limit.cfg" pass ;;
  r09-checkinsert)    run "${R09}_CheckThenInsert.cfg" violation ;;
  r09-memory)         run "${R09}_Memory.cfg" violation ;;
  r09-byoffset)       run "${R09}_ByOffset.cfg" violation ;;
  r09-slotdup)        run "${R09}_SlotAsDuplicate.cfg" violation ;;
  r09-reject)         run "${R09}_RejectConflict.cfg" violation ;;
  r09-commitfirst)    run "${R09}_CommitFirst.cfg" violation ;;
  r10-safe)           run "${R10}.cfg" pass ;;
  r10-concurrent)     run "${R10}_Concurrent.cfg" pass ;;
  r10-request)        run "${R10}_Request.cfg" violation ;;
  r10-before)         run "${R10}_BeforeCommit.cfg" violation ;;
  r10-after)          run "${R10}_AfterCommit.cfg" violation ;;
  r10-removefirst)    run "${R10}_RemoveFirst.cfg" violation ;;
  r01) run_r01 || failed=1; summary $failed ;;
  r02) run_r02 || failed=1; summary $failed ;;
  r03) run_r03 || failed=1; summary $failed ;;
  r04) run_r04 || failed=1; summary $failed ;;
  r04.5) run_r04_5 || failed=1; summary $failed ;;
  r05) run_r05 || failed=1; summary $failed ;;
  r06) run_r06 || failed=1; summary $failed ;;
  r07) run_r07 || failed=1; summary $failed ;;
  r08) run_r08 || failed=1; summary $failed ;;
  r09) run_r09 || failed=1; summary $failed ;;
  r10) run_r10 || failed=1; summary $failed ;;
  all) run_r01 || failed=1; run_r02 || failed=1; run_r03 || failed=1; run_r04 || failed=1; run_r04_5 || failed=1; run_r05 || failed=1; run_r06 || failed=1; run_r07 || failed=1; run_r08 || failed=1; run_r09 || failed=1; run_r10 || failed=1; summary $failed ;;
  *) echo "usage: $0 [all|r01|r02|r03|r04|r04.5|r05|r06|r07|r08|r09|r10|safe|fromzero|naive|nonidem|ambiguous|loss|lossnoguard|multi|multiloss|r02-safe|r02-multi|r02-loss|r02-naive|r02-nonidem|r02-lossnoguard|r03-safe|r03-concurrent|r03-loss|r03-noid|r03-compensate|r03-lossnoguard|r04-safe|r04-separate|r04-commitonreject|r04.5-safe|r04.5-concurrent|r04.5-loss|r04.5-norecovery|r04.5-nomark|r04.5-settlebefore|r05-safe|r05-concurrent|r05-loss|r05-nocheck|r05-rejectreplay|r06-safe|r06-concurrent|r06-loss|r06-nocheck|r06-checkbefore|r06-rejectreplay|r07-safe|r07-concurrent|r07-loss|r07-cached|r07-readonce|r07-afterread|r07-nowait|r07-rejectreplay|r08-safe|r08-concurrent|r08-nolookup|r08-nolookuploss|r08-ignorefail|r08-byuser|r09-safe|r09-limit|r09-checkinsert|r09-memory|r09-byoffset|r09-slotdup|r09-reject|r09-commitfirst|r10-safe|r10-concurrent|r10-request|r10-before|r10-after|r10-removefirst]"; exit 2 ;;
esac
