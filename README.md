# 형식 명세 기반 선착순 쿠폰 발급 시스템

"1만 장 한도에서 10,001번째 쿠폰은 발급되지 않는다"는 성질을 TLA+로 먼저 명세하고 TLC로 검증했습니다. 그다음 명세의 액션·변수·상수 이름 그대로 구현한 MSA입니다.

- Spring Boot 4.2.1, Java 25, Gradle 9.9.4 (start.spring.io 기본값)
- 캠페인: 캠페인 하나에 쿠폰 한 종. 총 한도와 회원별 한도, 발급 대상 등급, 발급 기간을 캠페인마다 정하고, 시작한 뒤에는 바꿀 수 없습니다
- Redis: 선점 카운터와 (회원, 자리)별 요청 ID, Lua 스크립트로 원자 선점
- Kafka: 발급 요청(`coupon-issued`)과 발급 이벤트(`coupon-issue-confirmed`). 둘 다 at-least-once
- DB: 발급 기록과 캠페인별 한도(`campaign`). 한도의 최종 방어선입니다. 로컬에서는 H2를 씁니다

```
client ──POST /api/coupons/{id}/issue──▶ coupon-api ──GET membership──▶ member-api
                                            │  (Request, CheckMember, CheckEligibility)
                                            │
                                            ├─ Redis Lua ── ReserveAtomic / PublishFailCompensate
                                            │
                                            └─ Kafka coupon-issued ── Publish / PublishAmbiguousFailure / PublishGiveUp
                                                         │
                                                         ▼
                                                 coupon-consumer ── issued_coupon (unique coupon_id, member_id, slot / request_id)
                                                   (ConsumeAndInsert,  + campaign (issued < total_limit 일 때만 +1)
                                                    CommitOffset)      + issued_event_outbox (같은 트랜잭션)
                                                         │
                                                         └─ Kafka coupon-issue-confirmed ── ReadOutbox / SendEvent / RemoveSent
```

| 모듈 | 포트 | 역할 |
|---|---|---|
| `member-api` | 8081 | 회원 가입, 회원 여부와 등급 확인 (명세의 `Members`, `grade`) |
| `coupon-api` | 8080 | 발급 요청, Redis 선점, Kafka 발행 (명세의 `Servers`) |
| `coupon-consumer` | 8082 | 캠페인 관리, Kafka 소비, DB 저장과 DB 한도 확인, 발급 이벤트 발행 (명세의 `coupon-consumer + DB`) |
| `coupon-common` | – | TLA+ 매핑 어노테이션, 이벤트 스키마, 명세 대조 테스트 도구 |

명세와 코드의 대응은 [docs/spec-mapping.md](docs/spec-mapping.md)에 있습니다.

## 명세 검증 (TLC)

```bash
./spec/tlc.sh all
```

| 요구사항 | 명세 | 핵심 성질 |
|---|---|---|
| R01 총 발급 한도 보장 | [`R01_CouponIssuance.tla`](spec/R01_CouponIssuance.tla) | `NoOverIssuance` |
| R02 회원별 한도 보장. 동시에 여러 번 요청해도 회원별 한도 준수 | [`R02_PerMemberLimit.tla`](spec/R02_PerMemberLimit.tla) | `MemberLimit` |
| R03 멱등성. 동일 요청 재시도로 추가 발급되지 않음 | [`R03_Idempotency.tla`](spec/R03_Idempotency.tla) | `OneIssuePerRequest` |
| R04 원자성. 발급 수량 차감과 쿠폰 생성의 성공·실패 일치 | [`R04_Atomicity.tla`](spec/R04_Atomicity.tla) | `QuantityMatchesCoupons` |
| R04.5 선점 복구. Redis에만 남은 선점은 재시도가 없어도 언젠가 쿠폰이 됨 | [`R04_5_ReservationRecovery.tla`](spec/R04_5_ReservationRecovery.tla) | `NoStrandedReservation`, `ReservationsSettle` |
| R05 발급 자격 검증. 대상이 아닌 회원에게 발급 금지 | [`R05_Eligibility.tla`](spec/R05_Eligibility.tla) | `OnlyEligibleIssued`, `NoFalseRejection` |
| R06 기간 검증. 발급 기간 외 신규 발급 금지 | [`R06_IssuePeriod.tla`](spec/R06_IssuePeriod.tla) | `NewReservationInPeriod`, `IssuedReservedInPeriod` |
| R07 캠페인 상태 검증. 일시 중지 및 종료된 캠페인 발급 금지 | [`R07_CampaignState.tla`](spec/R07_CampaignState.tla) | `NoReservationAfterStop`, `IssuedReservedBeforeStop` |
| R08 장애 복구. 발급 완료 후 응답 유실 시 기존 결과 반환 | [`R08_LostResponse.tla`](spec/R08_LostResponse.tla) | `ExistingResultReturned`, `IssuedNeverDenied` |
| R09 메시지 중복 처리. Kafka 이벤트 중복 소비에도 중복 발급 방지 | [`R09_DuplicateConsumption.tla`](spec/R09_DuplicateConsumption.tla) | `OneIssuePerRequest`, `QuantityMatchesCoupons`, `RejectedOnlyAtLimit` |
| R10 이벤트 발행 정합성. 실제 발급 내역과 발급 이벤트의 일치 | [`R10_EventConsistency.tla`](spec/R10_EventConsistency.tla) | `EventHasCoupon`, `CouponHasEvent`, `EveryCouponAnnounced` |

### R01 총 발급 한도

| 모델 | 설계 | 결과 |
|---|---|---|
| `R01_CouponIssuance.cfg` | 안전한 설계. 9,997장 발급 시점부터 한도 10,000장까지, 서버 3대, 회원 4명 | 통과 (약 1분) |
| `R01_CouponIssuance_FromZero.cfg` | 안전한 설계. 한도 3장으로 0장부터 매진까지 | 통과 (약 1분) |
| `R01_CouponIssuance_Multi.cfg` | 안전한 설계. 회원당 2장, 총 한도와 회원별 한도를 함께 검사 | 통과 (약 1분) |
| `R01_CouponIssuance_MultiRedisDataLoss.cfg` | 안전한 설계. 회원당 2장 + Redis 데이터 유실 | 통과 (약 1분) |
| `R01_CouponIssuance_NaiveRedis.cfg` | Redis에서 읽고 나서 따로 증가 (GET 후 INCR) | 10,001장 반례 |
| `R01_CouponIssuance_NonIdempotentConsumer.cfg` | 다시 전달된 메시지를 또 INSERT | 10,001장 반례 |
| `R01_CouponIssuance_CompensateOnAmbiguous.cfg` | 발행 타임아웃을 실패로 보고 선점을 되돌림 | 10,001장 반례 |
| `R01_CouponIssuance_RedisDataLoss.cfg` | 안전한 설계 + Redis 데이터 유실 장애 | 통과 (약 10초) |
| `R01_CouponIssuance_RedisDataLossNoDbGuard.cfg` | Redis 데이터 유실 + DB 한도 확인 없음 | 10,001장 반례 |

`./spec/tlc.sh naive`처럼 모델 하나만 실행할 수도 있습니다. 반례 모델은 각각 1초 안에 끝납니다.

R01의 안전한 설계 모델은 모두 대칭 축소(`SYMMETRY Symmetry`)를 씁니다. 서버끼리, 회원끼리 이름만 바꾼 상태를 하나로 보는 방식으로, 메인 모델의 상태 수가 약 1억 개에서 84만 개로 줄었습니다. 이 축소는 명세가 서버와 회원을 대칭으로 다룰 때만 쓸 수 있습니다. 특정 서버나 회원을 따로 다루는 조건을 명세에 넣으면 cfg에서 `SYMMETRY`를 빼야 합니다.

반례 모델 중 Redis 단계의 결함을 보이는 세 개(`NaiveRedis`, `NonIdempotentConsumer`, `CompensateOnAmbiguous`)는 그 결함만 드러나도록 DB 한도 확인을 끄고 검사합니다.

### R02 회원별 한도

| 모델 | 설계 | 결과 |
|---|---|---|
| `R02_PerMemberLimit.cfg` | 안전한 설계. 회원당 1장, 회원 2명, 서버 3대 | 통과 |
| `R02_PerMemberLimit_Multi.cfg` | 안전한 설계. 회원당 2장, 한 회원이 서버 3대에 동시 요청 | 통과 |
| `R02_PerMemberLimit_RedisDataLoss.cfg` | 안전한 설계 + Redis 데이터 유실 장애 | 통과 |
| `R02_PerMemberLimit_NaiveRedis.cfg` | 회원의 수령 여부를 읽고 나서 따로 기록 | 한 회원에게 2장 반례 |
| `R02_PerMemberLimit_NonIdempotentConsumer.cfg` | 다시 전달된 메시지를 또 INSERT | 한 회원에게 2장 반례 |
| `R02_PerMemberLimit_RedisDataLossNoDbGuard.cfg` | Redis 데이터 유실 + DB 유니크 제약 없음 | 한 회원에게 2장 반례 |

R02만 실행하려면 `./spec/tlc.sh r02`를 씁니다. 모델마다 몇 초 안에 끝납니다. 반례 모델은 해당 결함만 드러나도록 DB 유니크 제약을 끄고 검사합니다.

회원마다 1번부터 회원별 한도까지 자리(slot)가 있고, 발급 한 장이 한 자리를 차지합니다. 재전달된 메시지는 자리가 같으므로 새 발급과 구분됩니다.

### R03 멱등성

| 모델 | 설계 | 결과 |
|---|---|---|
| `R03_Idempotency.cfg` | 안전한 설계. 회원 2명, 총 3장, 회원당 2장, 재시도 포함 요청 4번 | 통과 (약 30초) |
| `R03_Idempotency_Concurrent.cfg` | 안전한 설계. 같은 회원의 요청과 재시도를 서버 3대가 동시에 처리 | 통과 (약 1분 30초) |
| `R03_Idempotency_RedisDataLoss.cfg` | 안전한 설계 + Redis가 선점과 요청 ID를 잃는 장애 | 통과 (약 20초) |
| `R03_Idempotency_NoRequestId.cfg` | 요청 ID를 확인하지 않음 | 같은 요청으로 2장 반례 |
| `R03_Idempotency_CompensateReplayed.cfg` | 재시도가 재사용한 자리를 보상 | 발행된 쿠폰의 자리가 비는 반례 |
| `R03_Idempotency_RedisDataLossNoDbGuard.cfg` | Redis 데이터 유실 + DB가 요청 ID를 확인하지 않음 | 같은 요청으로 2장 반례 |

R03만 실행하려면 `./spec/tlc.sh r03`을 씁니다.

### R04 원자성

| 모델 | 설계 | 결과 |
|---|---|---|
| `R04_Atomicity.cfg` | 안전한 설계. 이벤트 5개, 컨슈머 3대, 한도 3장. 어느 단계에서든 실패하고 재전달될 수 있음 | 통과 |
| `R04_Atomicity_SeparateTransactions.cfg` | 쿠폰 생성과 수량 차감을 따로 커밋 | 쿠폰만 생기고 수량은 그대로인 반례 |
| `R04_Atomicity_CommitOnReject.cfg` | 남은 수량이 없는데 롤백하지 않고 커밋 | 쿠폰만 생기고 수량은 그대로인 반례 |

R04만 실행하려면 `./spec/tlc.sh r04`를 씁니다. 모델마다 1초 안에 끝납니다. R01~R03은 DB 저장(`ConsumeAndInsert`)을 쪼개지지 않는 한 단계로 두는데, R04는 그 단계를 SQL 문장과 커밋으로 나누어 이 가정이 성립하는지 확인합니다.

### R04.5 선점 복구

| 모델 | 설계 | 결과 |
|---|---|---|
| `R04_5_ReservationRecovery.cfg` | 안전한 설계. 안전성과 진행성(언젠가 반드시 발급됨)을 함께 검사 | 통과 (약 10초) |
| `R04_5_ReservationRecovery_Concurrent.cfg` | 안전한 설계. 회원 2명, 서버 2대, 복구 작업 2개가 동시에 실행 | 통과 (약 1분) |
| `R04_5_ReservationRecovery_RedisDataLoss.cfg` | 안전한 설계 + Redis 데이터 유실 장애 | 통과 |
| `R04_5_ReservationRecovery_NoRecovery.cfg` | 복구 작업이 없음 (R04까지의 설계) | 선점만 영원히 남는 반례 |
| `R04_5_ReservationRecovery_NoMark.cfg` | 복구 작업이 고른 자리를 표시하지 않음 | 발행된 쿠폰의 자리가 비는 반례 |
| `R04_5_ReservationRecovery_SettleBeforePublish.cfg` | 발행하기 전에 미확인 목록에서 뺌 | 선점의 행방을 잃는 반례 |

R04.5만 실행하려면 `./spec/tlc.sh r04.5`를 씁니다. 진행성은 Kafka와 Redis의 장애가 영원히 이어지지는 않는다고 가정합니다.

### R05 발급 자격 검증

| 모델 | 설계 | 결과 |
|---|---|---|
| `R05_Eligibility.cfg` | 안전한 설계. 회원 2명, 서버 2대. 처리 도중에도 등급이 바뀜 | 통과 |
| `R05_Eligibility_Concurrent.cfg` | 안전한 설계. 같은 요청을 서버 3대가 동시에 처리하는 동안 등급이 바뀜 | 통과 |
| `R05_Eligibility_RedisDataLoss.cfg` | 안전한 설계 + Redis 데이터 유실 장애 | 통과 |
| `R05_Eligibility_NoCheck.cfg` | 등급을 확인하지 않음 (R04.5까지의 설계) | 대상이 아닌 회원에게 발급되는 반례 |
| `R05_Eligibility_RejectReplay.cfg` | 대상이 아니면 앞선 선점을 보지 않고 거절 | 쿠폰이 발급될 요청을 거절하는 반례 |

R05만 실행하려면 `./spec/tlc.sh r05`를 씁니다. 모델마다 몇 초 안에 끝납니다.

대상은 회원 등급으로 정합니다. 등급은 `BASIC`, `SILVER`, `GOLD`, `VIP`이고, 캠페인마다 발급할 등급을 하나 이상 고릅니다. 자격은 요청을 처리할 때의 등급으로 판정하며, 그 뒤에 등급이 바뀌어도 발급을 취소하지 않습니다.

### R06 기간 검증

| 모델 | 설계 | 결과 |
|---|---|---|
| `R06_IssuePeriod.cfg` | 안전한 설계. 회원 2명, 서버 2대. 처리 단계 사이 어디서든 시작·종료 시각이 지남 | 통과 |
| `R06_IssuePeriod_Concurrent.cfg` | 안전한 설계. 같은 요청을 서버 3대가 동시에 처리하는 동안 종료 시각이 지남 | 통과 |
| `R06_IssuePeriod_RedisDataLoss.cfg` | 안전한 설계 + Redis 데이터 유실 장애 | 통과 |
| `R06_IssuePeriod_NoCheck.cfg` | 기간을 확인하지 않음 (R05까지의 설계) | 기간 밖에서 발급되는 반례 |
| `R06_IssuePeriod_CheckBeforeReserve.cfg` | 선점하기 전에 따로 기간을 확인 | 확인한 뒤 종료 시각이 지나 기간 밖에서 선점되는 반례 |
| `R06_IssuePeriod_RejectReplay.cfg` | 기간 밖이면 앞선 선점을 보지 않고 거절 | 쿠폰이 발급될 요청을 거절하는 반례 |

R06만 실행하려면 `./spec/tlc.sh r06`을 씁니다. 모델마다 몇 초 안에 끝납니다.

"신규 발급"은 새 자리를 선점하는 것입니다. 기간 안에 선점한 요청은 재시도, 장애 복구, DB 저장이 종료 시각을 넘겨도 끝까지 발급합니다. 시작 시각은 기간에 들어가고 종료 시각은 들어가지 않습니다.

### R07 캠페인 상태 검증

| 모델 | 설계 | 결과 |
|---|---|---|
| `R07_CampaignState.cfg` | 안전한 설계. 서버 2대, 중지·재개·종료가 아무 때나 일어남 | 통과 |
| `R07_CampaignState_Concurrent.cfg` | 안전한 설계. 서버 3대가 서로 다른 때에 읽은 상태를 들고 있음 | 통과 |
| `R07_CampaignState_RedisDataLoss.cfg` | 안전한 설계 + Redis 데이터 유실 장애 | 통과 |
| `R07_CampaignState_CachedState.cfg` | 시작한 캠페인을 계속 캐시 (R06까지의 설계) | 중지한 뒤 발급되는 반례 |
| `R07_CampaignState_ReadOnce.cfg` | 요청마다 상태를 읽지만 유효 시간이 없음 | 읽은 뒤 멈췄다 깨어난 서버가 발급하는 반례 |
| `R07_CampaignState_LeaseAfterRead.cfg` | 유효 시간을 응답받은 때부터 셈 | 늦게 도착한 응답으로 발급하는 반례 |
| `R07_CampaignState_NoWait.cfg` | 유효 시간이 지나기 전에 중지 성공으로 응답 | 중지 응답 뒤 발급되는 반례 |
| `R07_CampaignState_RejectReplay.cfg` | 멈췄으면 앞선 선점을 보지 않고 거절 | 쿠폰이 발급될 요청을 거절하는 반례 |

R07만 실행하려면 `./spec/tlc.sh r07`을 씁니다. 안전한 모델은 하나에 1분 안팎 걸립니다.

보장하는 것은 "중지·종료 요청이 성공으로 응답한 뒤에는 새 자리가 선점되지 않는다"입니다. 그 전에 선점한 요청은 재시도, 장애 복구, DB 저장까지 끝까지 발급합니다. 중지는 재개할 수 있고 종료는 되돌릴 수 없습니다.

### R08 장애 복구 (응답 유실)

| 모델 | 설계 | 결과 |
|---|---|---|
| `R08_LostResponse.cfg` | 안전한 설계. 회원 2명이 1장을 두고 경쟁. Redis 유실, Kafka 실패, DB 확인 실패가 일어남 | 통과 |
| `R08_LostResponse_Concurrent.cfg` | 안전한 설계. 한 회원의 같은 요청과 다른 요청을 서버 3대가 동시에 처리 | 통과 |
| `R08_LostResponse_NoLookup.cfg` | DB를 확인하지 않음 (R07까지의 설계). Kafka 발행만 실패 | 발급된 요청에 "발급됨"이 아닌 답을 하는 반례 |
| `R08_LostResponse_NoLookupDataLoss.cfg` | DB를 확인하지 않음 + Redis 데이터 유실 | 발급된 요청을 거절하는 반례 |
| `R08_LostResponse_IgnoreLookupFailure.cfg` | DB를 확인하지 못했는데 원래 답을 그대로 함 | 발급된 요청을 거절하는 반례 |
| `R08_LostResponse_LookupByUser.cfg` | 요청 ID가 아니라 회원으로 찾음 | 발급되지 않은 요청에 "발급됨"으로 답하는 반례 |

R08만 실행하려면 `./spec/tlc.sh r08`을 씁니다. 모델마다 몇 초 안에 끝납니다.

"발급 완료"는 DB에 쿠폰이 저장된 것입니다. 그 뒤에 같은 `requestId`로 재시도하면 Redis가 기록을 잃었거나, Kafka가 멈췄거나, 캠페인이 끝났어도 `ISSUED`로 답합니다.

### R09 메시지 중복 처리

| 모델 | 설계 | 결과 |
|---|---|---|
| `R09_DuplicateConsumption.cfg` | 안전한 설계. 컨슈머 2대. 재발행, 컨슈머 종료, 동시 처리, 오프셋 되감기가 모두 일어남 | 통과 |
| `R09_DuplicateConsumption_Limit.cfg` | 안전한 설계. 회원 2명이 한도 1장을 두고 경쟁. 컨슈머 3대 | 통과 |
| `R09_DuplicateConsumption_CheckThenInsert.cfg` | 먼저 조회하고 나서 저장 | 두 컨슈머가 동시에 저장해 2장 반례 |
| `R09_DuplicateConsumption_Memory.cfg` | 처리한 요청을 컨슈머 메모리에만 기억 | 재시작한 컨슈머가 다시 저장해 2장 반례 |
| `R09_DuplicateConsumption_ByOffset.cfg` | 처리한 오프셋으로 중복을 판단 | 재발행된 이벤트로 2장 반례 |
| `R09_DuplicateConsumption_SlotAsDuplicate.cfg` | 자리만 같아도 중복으로 처리 (R08까지의 구현) | 발급되지 않은 요청을 중복으로 버리는 반례 |
| `R09_DuplicateConsumption_RejectConflict.cfg` | 자리가 겹치면 거절 | 회원별 한도가 남았는데 발급되지 않는 반례 |
| `R09_DuplicateConsumption_CommitFirst.cfg` | 받자마자 오프셋을 커밋 | 발급이 사라지는 반례 |

R09만 실행하려면 `./spec/tlc.sh r09`를 씁니다. 모델마다 몇 초 안에 끝납니다.

### R10 이벤트 발행 정합성

| 모델 | 설계 | 결과 |
|---|---|---|
| `R10_EventConsistency.cfg` | 안전한 설계. 아웃박스와 릴레이 2대. 발급 이벤트가 언젠가 나가는지도 확인 | 통과 |
| `R10_EventConsistency_Concurrent.cfg` | 안전한 설계. 컨슈머 2대와 릴레이 2대, 회원별 한도 2장에 요청 3건 | 통과 |
| `R10_EventConsistency_Request.cfg` | `coupon-api`의 발급 요청을 발급 이벤트로 씀 (R09까지의 구현) | 쿠폰 없는 이벤트 반례 |
| `R10_EventConsistency_BeforeCommit.cfg` | 저장하기 전에 직접 발행 | 쿠폰 없는 이벤트 반례 |
| `R10_EventConsistency_AfterCommit.cfg` | 저장한 뒤 직접 발행 | 그 사이에 죽어 이벤트가 영영 나가지 않는 반례 |
| `R10_EventConsistency_RemoveFirst.cfg` | outbox에서 지우고 나서 발행 | 발행에 실패해 이벤트가 사라지는 반례 |

R10만 실행하려면 `./spec/tlc.sh r10`을 씁니다. 모델마다 몇 초 안에 끝납니다.

`coupon-issued`는 DB에 저장하기 전에 나가는 발급 **요청**입니다. 한도로 거절되거나 다른 자리에 저장될 수 있으므로, 실제로 발급됐는지 알아야 하는 시스템은 `coupon-issue-confirmed`를 읽어야 합니다.

## 구현이 지키는 규칙

명세가 통과한 근거이므로, 코드를 고칠 때도 지켜야 합니다.

1. **Redis 선점은 Lua 스크립트 하나로 처리합니다.** 같은 요청 ID 확인, 회원의 빈 자리 확인, 총 한도 확인, 증가가 한 번에 원자적으로 실행됩니다 (`reserve_atomic.lua`). 보상(`publish_fail_compensate.lua`)은 이 요청이 선점했고 재사용된 적 없는 자리를 실제로 지웠을 때만 카운터를 줄입니다.
2. **DB에는 `(coupon_id, member_id, slot)` 유니크 제약을 겁니다.** Kafka가 같은 메시지를 다시 전달해도 한 장만 남습니다. 자리 번호는 1부터 회원별 한도까지만 받으므로 이 제약이 회원별 한도의 최종 방어선이기도 합니다.
3. **DB도 한도를 확인합니다.** 발급 INSERT와 같은 트랜잭션에서 `campaign.issued < total_limit`일 때만 1을 올리고, 아니면 롤백합니다. Redis가 데이터를 잃어도 DB가 10,001번째를 거절합니다.
4. **확실한 실패에서만 선점을 되돌립니다.** Kafka 발행이 확실히 실패했고, 앞서 결과가 불확실한 시도도 없었고 재시도가 그 자리를 재사용한 적도 없는 경우입니다. 타임아웃이나 권한·인증 오류처럼 기록 여부를 모르는 실패는 보상하지 않고 다시 발행합니다. 재시도를 다 써도 결과를 모르면 선점을 유지한 채 `PUBLISH_PENDING`으로 끝내고, 나머지는 복구 작업에 맡깁니다. 이때 쿠폰은 덜 발급될 수는 있어도 더 발급되지는 않습니다.
5. **시작한 캠페인의 한도, 대상 등급, 발급 기간은 바꾸지 않습니다.** 명세는 이 값들을 상수로 두고, coupon-api는 시작한 캠페인의 값을 캐시합니다. 시작 여부 확인과 변경은 UPDATE 한 문장으로 처리합니다.
6. **같은 요청 ID에는 같은 자리를 돌려줍니다.** 재시도는 새 자리를 받지 않고 원래 자리로 같은 메시지를 다시 발행합니다. 앞선 요청이 발행 전에 죽었으면 이때 발급되고, 이미 발행됐으면 DB가 중복을 무시합니다. DB의 `(coupon_id, member_id, request_id)` 유니크 제약은 Redis가 요청 ID를 잃었을 때의 최종 방어선입니다.
7. **수량 차감과 쿠폰 생성은 한 트랜잭션입니다.** `IssuedCouponWriter#insert`에서 두 SQL이 모두 성공해야 커밋하고, 하나라도 실패하면 둘 다 롤백합니다. 이 메서드 안에서 예외를 삼키거나 두 SQL을 다른 트랜잭션으로 나누면 안 됩니다.
8. **선점은 발행이 확인될 때까지 미확인 목록에 둡니다.** 선점과 목록 추가는 같은 Lua 스크립트에서 하고, 브로커 ack를 받은 뒤에만 뺍니다. 복구 작업(`PendingReservationReconciler`)은 목록에 오래 남은 선점을 같은 요청 ID로 다시 발행하며, 실패해도 선점을 되돌리지 않습니다.
9. **새 자리는 대상 등급인 요청만 선점합니다.** 등급은 캐시하지 않고 요청마다 `member-api`에서 읽으며, 읽지 못하면 선점하지 않고 5xx로 응답합니다. 대상이 아닌 요청은 `reserve_atomic.lua`가 같은 요청 ID의 선점이 없는지 확인한 뒤에 거절합니다. 이 확인보다 먼저 거절하면, 대상일 때 발급받고 재시도한 회원에게 "대상이 아님"이라고 잘못 답합니다.
10. **발급 기간은 선점하는 Lua 스크립트 안에서 Redis 시계로 확인합니다.** `coupon-api`가 자기 시계로 미리 확인하면 서버마다 판정이 다를 수 있고, 확인한 뒤 선점하기 전에 종료 시각이 지날 수 있습니다. 자격과 마찬가지로 같은 요청 ID의 선점이 없는지 확인한 뒤에 거절합니다.
11. **캠페인 상태는 정해진 시간(`coupon.campaign.state-lease`, 2초) 동안만 믿습니다.** `coupon-api`는 상태를 읽기 전의 Redis 시각부터 유효 시간을 세고, 만료 여부는 선점하는 Lua 스크립트가 확인합니다. 중지·종료는 DB에 저장한 뒤 이 시간과 여유(`stop-margin`)만큼 기다렸다가 응답합니다. 상태를 다시 읽지 못하면 새로 발급하지 않고 503으로 응답합니다.
12. **`ISSUED`가 아닌 답을 하기 전에 DB에서 같은 요청의 쿠폰을 찾습니다.** 있으면 `ISSUED`로 답합니다. DB를 확인하지 못하면 거절하지 않고 503으로 응답해 재시도하게 합니다. 발급에 성공한 요청은 조회하지 않습니다.
13. **메시지 중복은 요청 ID로만 판단합니다.** 확인과 저장은 DB 유니크 제약으로 한 번에 하고, 오프셋은 처리한 뒤에 커밋합니다. 자리는 같은데 요청이 다르면 중복이 아니라 Redis가 자리를 잃은 것이므로, 회원의 빈 자리에 발급합니다. 빈 자리가 없을 때만 `REJECTED_BY_MEMBER_LIMIT`로 거절합니다. 그래서 DB의 자리 번호는 메시지나 Redis의 자리 번호와 다를 수 있고, 같은 발급인지는 요청 ID로 비교해야 합니다.
14. **발급 이벤트는 쿠폰과 같은 트랜잭션에서 outbox에 남기고, Kafka의 ack를 받은 뒤에만 지웁니다.** 이벤트의 내용은 발급 요청이 아니라 저장된 쿠폰에서 만듭니다. 컨슈머가 Kafka로 직접 보내면 롤백되거나 도중에 죽었을 때 발급 내역과 어긋납니다. 같은 이벤트가 두 번 나갈 수 있으므로 받는 쪽은 `eventId`로 중복을 걸러야 합니다.

## 테스트

```bash
./gradlew test
```

- 명세 대조 테스트는 코드의 이름이 명세와 어긋나면 실패합니다.
- `ReserveAtomicRedisTest`는 Testcontainers로 실제 Redis를 띄우고, 회원 10,500명이 동시에 요청하는 상황을 검사합니다. Docker가 없으면 건너뜁니다.
- `CouponIssuedConsumerKafkaTest`는 내장 Kafka에서 재전달과 중복 메시지를 검사합니다.
- `PendingReservationReconcilerTest`는 복구 순서와 실패했을 때의 동작을, `ReserveAtomicRedisTest`는 미확인 목록의 Lua 스크립트를 실제 Redis에서 검사합니다.
- `IssueAtomicityTest`는 발급 트랜잭션을 단계마다 실패시키고, 동시에 처리하는 동안에도 차감된 수량과 쿠폰 수가 같은지 검사합니다.
- `CampaignServiceTest`는 시작과 한도 변경이 동시에 일어나도 시작할 때의 한도가 유지되는지 검사합니다.

## 로컬 실행과 종단 간 검증

```bash
docker compose up -d
```

```bash
./gradlew :member-api:bootRun --args='--member.seed.count=12000'
```

```bash
./gradlew :coupon-api:bootRun
```

```bash
./gradlew :coupon-consumer:bootRun
```

```bash
./scripts/verify-no-over-issuance.sh
```

검증 스크립트는 캠페인을 만들어 시작한 뒤, 회원 100명이 회원별 한도보다 많이 동시에 요청하고 다른 100명이 같은 요청 ID로 여러 번 요청합니다. 이어서 나머지 회원이 요청해 모두 10,500명이 됩니다. 그런 다음 총 한도와 회원별 한도, 요청당 한 장, 차감된 수량과 쿠폰 수의 일치, `redisCount = redisSlots`가 성립하는지, 시작 전 요청과 시작 뒤 한도 변경이 거절됐는지 확인합니다. 한도를 바꿔 실행할 수도 있습니다.

```bash
TOTAL_LIMIT=1000 PER_MEMBER_LIMIT=2 USERS=1200 ./scripts/verify-no-over-issuance.sh
```

Redis 유실까지 확인하려면 다음처럼 실행합니다. 1차 요청 뒤 이 쿠폰의 Redis 키를 지우고 새 회원 1,500명이 더 요청하게 합니다. Redis는 이들을 모두 통과시키지만 DB 한도 확인이 막아야 합니다.

```bash
REDIS_LOSS_USERS=1500 ./scripts/verify-no-over-issuance.sh
```

선점 복구는 별도 스크립트로 확인합니다. Kafka를 잠시 멈춰 `PUBLISH_PENDING`을 일으킨 뒤, 재시도 없이도 모두 발급되는지 봅니다. 기본 설정으로는 2분 남짓 걸리고, 빨리 보는 방법은 스크립트 주석에 있습니다.

```bash
./scripts/verify-reservation-recovery.sh
```

발급 자격은 VIP 전용 캠페인에 VIP와 BASIC 회원이 섞여 요청하는 스크립트로 확인합니다. 발급 뒤 등급을 바꾸고 재시도하는 경우도 봅니다. 회원 등급을 바꾸고 끝나면 `BASIC`으로 되돌리므로 로컬에서만 실행하세요.

```bash
./scripts/verify-eligibility.sh
```

발급 기간은 기간이 4초인 캠페인에 시작 전부터 종료 뒤까지 계속 요청하는 스크립트로 확인합니다.

```bash
./scripts/verify-issue-period.sh
```

캠페인 상태는 계속 요청하면서 중지, 재개, 종료하는 스크립트로 확인합니다. `coupon-api`를 여러 대 띄웠으면 `COUPON_APIS`에 모두 적습니다.

```bash
./scripts/verify-campaign-state.sh
```

응답 유실은 요청만 보내고 연결을 끊은 뒤 재시도하는 스크립트로 확인합니다. Kafka를 잠시 멈추고 해당 쿠폰의 Redis 키를 지웁니다.

```bash
./scripts/verify-lost-response.sh
```

메시지 중복은 발급이 끝난 이벤트를 토픽에 세 번씩 다시 넣는 스크립트로 확인합니다. Redis가 자리를 잃은 뒤의 새 요청이 회원별 한도까지 발급되는지도 확인합니다.

```bash
./scripts/verify-duplicate-consumption.sh
```

발급 이벤트와 실제 발급 내역은 다음 스크립트로 대조합니다. 이미 있는 쿠폰만 대조하려면 `CHECK_ONLY=1 COUPON_ID=...`를 줍니다.

```bash
./scripts/verify-event-consistency.sh
```

## API

| 메서드 | 경로 | 설명 |
|---|---|---|
| POST | `:8081/api/members` | `{"memberId","name","grade"}` 회원 가입. `grade`를 생략하면 `BASIC` |
| PUT | `:8081/api/members/{memberId}/grade` | `{"grade"}` 등급 변경 |
| GET | `:8081/api/members/{userId}/membership` | 회원 여부와 지금 등급. `member`, `grade` |
| POST | `:8082/api/campaigns` | `{"couponId","name","totalLimit","perMemberLimit","eligibleGrades","period"}` 캠페인 등록. `perMemberLimit`은 100까지. `eligibleGrades`를 생략하면 모든 등급이 대상. `period`는 `{"opensAt","closesAt"}`이고 생략한 시각은 제한 없음 |
| GET | `:8082/api/campaigns/{couponId}` | 캠페인 조회 |
| PUT | `:8082/api/campaigns/{couponId}/limits` | `{"totalLimit","perMemberLimit"}` 한도 변경. 시작했으면 409 |
| PUT | `:8082/api/campaigns/{couponId}/eligible-grades` | `{"eligibleGrades"}` 대상 등급 변경. 시작했으면 409 |
| PUT | `:8082/api/campaigns/{couponId}/period` | `{"opensAt","closesAt"}` 발급 기간 변경. 시작했으면 409 |
| GET | `:8082/api/campaigns/started` | 시작한 캠페인의 쿠폰 id 목록. 복구 작업이 씁니다 |
| POST | `:8082/api/campaigns/{couponId}/start` | 캠페인 시작. 설정을 고정하고 요청을 받기 시작합니다. 발급은 발급 기간 안에만 됩니다 |
| POST | `:8082/api/campaigns/{couponId}/pause` | 일시 중지. 새 발급이 완전히 멈춘 뒤에 응답하므로 약 2.2초 걸립니다. 시작 전이거나 종료했으면 409 |
| POST | `:8082/api/campaigns/{couponId}/resume` | 재개. 길어야 2초 뒤에 반영됩니다. 시작 전이거나 종료했으면 409 |
| POST | `:8082/api/campaigns/{couponId}/end` | 종료. 되돌릴 수 없습니다. 중지처럼 완전히 멈춘 뒤에 응답합니다. 시작 전이면 409 |
| POST | `:8080/api/coupons/{couponId}/issue` | `{"userId","requestId"}` 발급 요청. 둘 다 필수이고 `requestId`는 64자까지. 결과는 `ISSUED`, `PUBLISH_PENDING`, `NOT_MEMBER`, `NOT_ELIGIBLE`, `PAUSED`, `ENDED`, `NOT_OPEN`, `CLOSED`, `MEMBER_LIMIT`, `SOLD_OUT`, `FAILED` 중 하나. 없는 캠페인은 404, 시작 전이면 409 |
| GET | `:8080/api/coupons/{couponId}/reservation` | `limit`, `perMemberLimit`, `redisCount`, `redisSlots`, `redisPending`(발행이 확인되지 않은 선점 수) |
| GET | `:8082/api/issued-coupons/{couponId}/count` | `dbCount`, `dbLimit`, `campaignIssued`, `unpublishedEvents`(아직 발행을 확인하지 못한 발급 이벤트 수) |
| GET | `:8082/api/issued-coupons/{couponId}/members/{memberId}/count` | 회원별 발급 수. `issued`, `perMemberLimit` |

발급 기간의 시각은 시간대를 포함한 ISO 8601 형식입니다(예: `2026-12-24T09:00:00+09:00`). 1밀리초 단위까지 봅니다.

`requestId`는 클라이언트가 정합니다(예: UUID). 쿠폰을 한 장 새로 요청할 때마다 새 값을 만들고, 응답을 못 받았거나 `PUBLISH_PENDING`, 5xx를 받아 재시도할 때는 같은 값을 보냅니다. 값은 캠페인과 회원별로 구분됩니다.

## 남은 한계

- 모델 검사는 작은 규모(서버 2~3대, 회원 3~5명)에서 모든 실행 순서를 확인한 것입니다. 모든 규모에 대한 수학적 증명은 아닙니다.
- 명세 대조 테스트는 이름이 일치하는지 확인합니다. 코드의 동작이 명세와 같은지는 단위·통합 테스트로 확인합니다.
- 중복 발급 방지는 클라이언트가 재시도할 때 같은 `requestId`를 보내야 동작합니다. 새 값을 보내면 새 요청으로 처리합니다. 이때도 회원별 한도는 넘지 않습니다.
- `PUBLISH_PENDING`으로 끝났거나 처리 도중 서버가 죽은 요청은 복구 작업이 이어서 발행합니다. 기본 설정으로는 선점한 지 1분이 지난 뒤이고, 그동안 `redisPending`에 나타납니다. Kafka 장애가 길어지면 그만큼 늦어집니다.
- 계속 실패해 DLT로 간 메시지는 복구 작업의 대상이 아닙니다. 발행은 확인됐기 때문입니다. 원인을 해결한 뒤 DLT의 메시지를 `coupon-issued`로 다시 보내거나, 같은 요청 ID로 다시 요청해야 합니다.
- Redis가 데이터를 잃으면 미확인 목록도 함께 잃습니다. 이때 아직 발행하지 않은 선점은 복구되지 않지만, 그 자리도 함께 풀립니다.
- 발급 기간은 Redis 서버의 시계를 따릅니다. 이 시계가 틀리면 그만큼 일찍 또는 늦게 열리고 닫히므로 NTP로 맞춰야 합니다.
- 종료 직전의 요청이 `FAILED`를 받으면 선점이 취소된 상태라, 종료 뒤에 재시도하면 `CLOSED`가 됩니다.
- `coupon-consumer`의 캠페인 API가 멈추면 2초 안에 새 발급도 멈춥니다(503). 중지됐는지 알 수 없는 채로 발급하지 않기 위해서입니다. 앞서 선점한 요청의 재시도는 됩니다.
- 중지·종료 보장은 Redis 시계가 뒤로 가지 않는다고 봅니다. 시계를 크게 되돌리거나 시계가 뒤처진 복제본으로 장애 조치하면, 그 차이만큼 발급이 더 이어질 수 있습니다.
- `state-lease`를 줄여 배포할 때는, 옛 값으로 읽은 상태가 만료될 때까지(옛 값만큼) 기다린 뒤에 중지·종료해야 합니다.
- 중지·종료 요청이 응답 없이 끊기면 상태는 바뀌었을 수 있습니다. 같은 요청을 다시 보내면 완전히 멈춘 뒤에 응답합니다.
- 캠페인 관리 API와 회원 등급 변경 API에는 인증이 없습니다.
- 자격은 `coupon-api`만 확인합니다. `coupon-issued` 토픽에 직접 쓴 메시지는 `coupon-consumer`가 등급을 확인하지 않고 처리합니다.
- Redis가 선점 기록을 잃었는데 쿠폰이 아직 DB에 저장되기 전(Kafka에 있는 동안)이면, 재시도가 거절될 수 있습니다. 쿠폰은 그대로 발급되고, 저장된 뒤 다시 재시도하면 `ISSUED`를 받습니다.
- 거절할 때마다 `coupon-consumer`의 DB를 한 번 조회하므로, 매진 뒤 요청이 몰리면 그만큼 `coupon-consumer`에 부하가 갑니다.
- DB에서 거절된 회원(`REJECTED_BY_DB_LIMIT`, `REJECTED_BY_MEMBER_LIMIT`)은 coupon-api에서 `ISSUED` 응답을 받은 상태입니다. 이 사실을 사용자에게 알리는 기능은 아직 없습니다.
- 발급 이벤트는 저장된 뒤 `coupon.outbox.interval`(200ms)마다 나갑니다. Kafka가 멈추면 그만큼 늦어지고, 그동안 `unpublishedEvents`에 나타납니다.
- 발급 이벤트의 순서는 보장하지 않습니다. 순서가 필요하면 `issuedAt`을 씁니다.
- R10을 적용하기 전에 저장된 쿠폰은 outbox에 없어 이벤트가 나가지 않습니다. 필요하면 `issued_coupon`의 id를 `issued_event_outbox`에 넣어 주면 됩니다.
