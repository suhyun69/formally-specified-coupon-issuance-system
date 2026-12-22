# TLA+ 명세 ↔ 코드 대응표

이 문서의 액션·변수·상수·불변식 표는 R01(총 발급 한도) 기준입니다. [R02(회원별 한도)](#r02-회원별-한도)와 [R03(멱등성)](#r03-멱등성), [R04(원자성)](#r04-원자성), [R04.5(선점 복구)](#r045-선점-복구), [R05(발급 자격 검증)](#r05-발급-자격-검증), [R06(기간 검증)](#r06-기간-검증), [R07(캠페인 상태 검증)](#r07-캠페인-상태-검증), [R08(응답 유실)](#r08-장애-복구-응답-유실), [R09(메시지 중복 처리)](#r09-메시지-중복-처리), [R10(이벤트 발행 정합성)](#r10-이벤트-발행-정합성)에만 있는 이름은 아래에 따로 정리했습니다. 대조 테스트는 열한 명세를 모두 검사합니다.

명세: [`spec/R01_CouponIssuance.tla`](../spec/R01_CouponIssuance.tla), 기준 모델: [`spec/R01_CouponIssuance.cfg`](../spec/R01_CouponIssuance.cfg)

코드에서는 `@TlaAction`, `@TlaVariable`, `@TlaConstant`, `@TlaInvariant` 어노테이션으로 이 대응을 표시합니다. 이 문서 내용은 테스트로도 검사합니다.

- **`TlaMappingCoverageTest`(coupon-common):** 명세의 모든 이름이 어느 모듈에 배정됐는지, 아니면 "모델 전용"으로 분류됐는지 확인합니다. 명세에 이름이 추가되면 이 테스트가 실패합니다.
- **`*SpecConformanceTest`(각 모듈):** 어노테이션에 붙은 이름이 명세에 실제로 있는지, 그리고 모듈이 맡은 이름이 코드에 빠짐없이 붙어 있는지 확인합니다.

대응표의 원본은 [`TlaMapping.java`](../coupon-common/src/testFixtures/java/com/coupon/common/tla/conformance/TlaMapping.java)입니다.

## 액션 (`Next`의 갈래)

| 명세 액션 | 모듈 | 코드 |
|---|---|---|
| `Request(s, u)` | coupon-api | `CouponIssueController#request`, `IssueProcess.request` |
| `CheckMember(s)` | coupon-api → member-api | `MemberClient#checkMember` → `MemberController#membership`, `MemberService#findGrade` |
| `ReserveAtomic(s)` | coupon-api | `CouponReservationRepository#reserveAtomic` + `scripts/reserve_atomic.lua` |
| `Publish(s)` | coupon-api | `CouponEventPublisher#publish` → `PublishOutcome.ACKED` |
| `PublishFailCompensate(s)` | coupon-api | `CouponIssueService#publishFailCompensate`, `CouponReservationRepository#publishFailCompensate` + `scripts/publish_fail_compensate.lua` |
| `PublishAmbiguousFailure(s)` | coupon-api | `CouponIssueService#publishAmbiguousFailure`, `IssueProcess#recordAmbiguousFailure` |
| `PublishGiveUp(s)` | coupon-api | `CouponIssueService#publishGiveUp` |
| `ConsumeAndInsert` | coupon-consumer | `CouponIssuedConsumer#consumeAndInsert`, `IssuedCouponWriter#insert` (INSERT + `CampaignRepository#incrementIfAvailable`을 한 트랜잭션에서 실행) |
| `CommitOffset` | coupon-consumer | `CouponIssuedConsumer#commitOffset` (`Acknowledgment#acknowledge`) |
| `ReadStock(s)`, `WriteStock(s)` | 모델 전용 | 잘못된 설계(`AtomicReserve = FALSE`)의 반례용 |
| `PublishAmbiguousFailureCompensate(s)` | 모델 전용 | 잘못된 설계(`CompensateOnAmbiguousFailure = TRUE`)의 반례용 |
| `ServerCrash(s)` | 모델 전용 | coupon-api 프로세스 종료. 외부 시스템 오류로 요청이 끝나는 경우(`CouponApiExceptionHandler`)도 효과가 같습니다 |
| `ConsumerCrash` | 모델 전용 | 커밋 전 컨슈머 종료. 리스너가 예외를 던지면 `DefaultErrorHandler`가 같은 메시지를 다시 전달합니다 |
| `RedisDataLoss` | 모델 전용 | Redis가 선점 데이터를 잃는 장애. AOF 없는 재시작, 장애 조치 중 복제 지연, 키 삭제 등이 해당합니다. `scripts/verify-no-over-issuance.sh`의 `REDIS_LOSS_USERS`로 실제로 일으켜 볼 수 있습니다 |

명세의 `Compensate(m)`는 액션이 아니라 보상 액션들이 쓰는 공용 정의입니다. `publish_fail_compensate.lua`가 이것을 구현합니다. 자리를 실제로 지웠을 때만 `DECR`하는 조건이 핵심인데, 이 조건이 없으면 Redis 유실 뒤 카운터가 두 번 줄어듭니다(TLC가 찾은 경우).

### `ConsumeAndInsert`의 판정 순서 (`IssuedCouponWriter#insert`)

| 순서 | 명세 | 코드 | 결과 |
|---|---|---|---|
| 1 | `IdempotentConsumer /\ m \in dbSlots` | `issued_coupon` INSERT가 유니크 제약(자리 또는 요청 ID) 위반 → 롤백 | `DUPLICATE_IGNORED` |
| 2 | `DbLimitGuard /\ dbCount >= Limit` | `campaign` 조건부 UPDATE가 0행 → `DbLimitReachedException` → 롤백 | `REJECTED_BY_DB_LIMIT` |
| 3 | 그 밖 | 커밋 | `INSERTED` |

`REJECTED_BY_DB_LIMIT`은 Redis만으로는 나올 수 없는 결과입니다. 이 결과가 나왔다면 Redis 유실 같은 사고가 있었다는 뜻이고, 그래서 `ERROR` 로그를 남깁니다. 이때 그 회원은 coupon-api에서 `ISSUED` 응답을 받았지만 쿠폰은 받지 못합니다.

### 발행 결과별 갈래 (`CouponIssueService#publishUntilDone`)

`replaying[s]`는 R03의 변수로, 재시도가 앞서 선점한 자리를 재사용했는지를 나타냅니다.

| `PublishOutcome` | 조건 | 명세 액션 | 응답 |
|---|---|---|---|
| `ACKED` | 상관없음 | `Publish` | `ISSUED` (202) |
| `DEFINITE_FAILURE` | `publishAttempts[s] = 0`이고 `~replaying[s]` | `PublishFailCompensate` | `FAILED` (503). 그 사이 재시도가 자리를 재사용했으면 선점을 유지하고 `PUBLISH_PENDING` (202) |
| `DEFINITE_FAILURE` | `publishAttempts[s] > 0` 또는 `replaying[s]` | `PublishGiveUp` | `PUBLISH_PENDING` (202) |
| `AMBIGUOUS_FAILURE` | `publishAttempts[s] < MaxPublishAttempts` | `PublishAmbiguousFailure` 뒤 재발행 | – |
| (시도 전) | `publishAttempts[s] = MaxPublishAttempts` | `PublishGiveUp` | `PUBLISH_PENDING` (202) |

`DEFINITE_FAILURE`이면서 `publishAttempts > 0`인 경우는 TLC가 `TopicOnlyReserved` 위반으로 찾아낸 경우입니다. 앞선 불확실한 시도에서 메시지가 이미 기록됐을 수 있으므로 보상하면 안 됩니다.

권한·인증 오류는 `AMBIGUOUS_FAILURE`입니다. Kafka 프로듀서는 `send` 한 번 안에서도 재시도하므로, 첫 전송이 기록되고 응답만 유실된 뒤 재시도가 권한 오류로 끝날 수 있습니다(`CouponEventPublisherClassifyTest`).

## 변수

| 명세 변수 | 모듈 | 코드 |
|---|---|---|
| `pc` | coupon-api | `IssueProcess.pc` (`Phase`: `idle`, `checkMember`, `reserve`, `publish`, R04.5의 `settle`) |
| `req` | coupon-api | `IssueProcess.req` (`NoUser`이면 `null`) |
| `reqSlot` | coupon-api | `IssueProcess.reqSlot` (`NoSlot`이면 0) |
| `publishAttempts` | coupon-api | `IssueProcess.publishAttempts` |
| `redisCount` | coupon-api | Redis 키 `coupon:{id}:count` (`CouponReservationRepository#redisCountKey`, `#redisCount`) |
| `redisSlots` | coupon-api | Redis Hash `coupon:{id}:slots`, 필드는 `slot:userId` (`#redisSlotsKey`, `#redisSlotsSize`) |
| `topic` | common | Kafka 토픽 `coupon-issued` (`CouponTopics.COUPON_ISSUED`), 원소는 `CouponIssuedEvent` |
| `offset` | coupon-consumer | 컨슈머 그룹 `coupon-consumer`의 커밋 오프셋 (`Acknowledgment`) |
| `redeliveries` | coupon-consumer | `KafkaHeaders.DELIVERY_ATTEMPT` |
| `dbCount` | coupon-consumer | `IssuedCouponRepository#countByCouponId`, `campaign.issued` (`Campaign#getIssued`) |
| `dbSlots` | coupon-consumer | 테이블 `issued_coupon` (`IssuedCoupon`), `#existsByCouponIdAndMemberIdAndSlot` |
| `seenCount` | 모델 전용 | 잘못된 설계(`ReadStock`/`WriteStock`) 전용 |
| `inFlight` | 모델 전용 | INSERT 후 오프셋 커밋 전 구간. Kafka 컨슈머 내부 상태입니다 |
| `redisDataLosses` | 모델 전용 | 장애 주입 횟수를 세는 모델 변수입니다 |

## 상수

| 명세 상수 | cfg 값 | 코드 / 설정 |
|---|---|---|
| `Limit` | 10000 | 캠페인의 `total_limit`. 원본은 coupon-consumer의 `campaign` 테이블이고, coupon-api는 `CampaignClient`로 읽습니다 |
| `PerMemberLimit` | 1, 2 | 캠페인의 `per_member_limit`. 원본과 읽는 방법은 `Limit`과 같습니다 |
| `Users` | 모델 값 | 요청 본문 `userId` (`IssueRequest#userId`) |
| `Members` | 모델 값 | member-api의 `member` 테이블 (`Member`) |
| `Servers` | 모델 값 | `CouponIssueService`를 동시에 실행하는 coupon-api 인스턴스와 요청 스레드 |
| `MaxPublishAttempts` | 2 (운영 3) | `coupon.publish.max-attempts` |
| `MaxRedelivery` | 2 (운영 5) | `coupon.consumer.max-redelivery` |
| `AtomicReserve` | `TRUE` | `CouponReservationRepository` (Lua 원자 선점) |
| `IdempotentConsumer` | `TRUE` | `IssuedCoupon`의 유니크 제약 `uk_issued_coupon_coupon_member_slot` |
| `CompensateOnAmbiguousFailure` | `FALSE` | `CouponEventPublisher#classify` (모르면 불확실한 실패로 분류) |
| `DbLimitGuard` | `TRUE` | `Campaign`, `CampaignRepository#incrementIfAvailable` |
| `MaxRedisDataLoss` | 0 (유실 모델 1) | 모델 전용. 장애 주입 범위입니다. 운영에서는 Redis 유실이 몇 번이든 일어날 수 있다고 봅니다 |
| `InitialIssued` | 9997 | 모델 전용. 모델 검사를 한도 근처에서 시작하기 위한 값이고, 운영에서는 0입니다 |
| `NoUser` | 모델 값 | 모델 전용. Java에서는 `null`입니다 |

명세의 인스턴스 하나가 캠페인 하나(쿠폰 한 종)입니다. 구현은 `couponId`별로 Redis 키, Kafka 파티션 키, DB 행을 나누므로 캠페인마다 명세의 인스턴스가 하나씩 있는 구조입니다. 명세가 두 한도를 상수로 두는 전제는 `CampaignRepository#changeLimitsIfNotStarted`가 지킵니다(`CampaignServiceTest`). 시작하지 않은 캠페인의 요청은 `Request`로 받아들이지 않습니다(`CampaignClient#getStarted`).

## 불변식과 성질

| 명세 | 확인하는 테스트 |
|---|---|
| `NoOverIssuance` | `CouponIssuedConsumerKafkaTest`: Redis가 한도보다 많은 회원을 통과시킨 상황, 동시 INSERT 10,500건 이상. `CampaignRepositoryTest`, `ConsumeAndInsertTest`, `scripts/verify-no-over-issuance.sh` |
| `RedisNoOverReserve` | `ReserveAtomicRedisTest`: 실제 Redis에 회원 10,500명이 동시에 요청 |
| `RedisConsistent` | `ReserveAtomicRedisTest`, `CouponIssueServiceTest` |
| `NoDuplicateIssuance` | `IssuedCouponRepositoryTest`, `ConsumeAndInsertTest`, `CouponIssuedConsumerKafkaTest` |
| `MemberLimit` | 아래 R02 참고 |
| `IssuedOnlyIfReserved` | `CouponIssueServiceTest`. Redis 유실이 없었던 동안만 요구합니다 |
| `TopicOnlyReserved` | `CouponIssueServiceTest`. Redis 유실이 없었던 동안만 요구합니다 |
| `OnlyMembersIssued` | `CouponIssueServiceTest`, `MemberApiTest` |
| `IssuedMonotonic` | `CouponIssuedConsumerKafkaTest`. 발급 기록을 지우거나 고치는 코드 경로가 없습니다 |
| `TypeOK` | 모델 전용. Java 타입 시스템이 보장합니다 |

`NoOverIssuance`는 두 방어선이 지킵니다.

1. **Redis (평소의 선착순 판정):** 아래 세 성질이 합쳐져 한도를 지킵니다. Redis가 데이터를 잃으면 둘째 줄이 깨집니다.
   - `dbCount = Cardinality(dbSlots)`: `NoDuplicateIssuance`
   - `dbSlots ⊆ topic의 메시지 ⊆ redisSlots`: `IssuedOnlyIfReserved`, `TopicOnlyReserved`
   - `Cardinality(redisSlots) ≤ Limit`: `RedisNoOverReserve`, `RedisConsistent`
2. **DB (최종 방어선):** `DbLimitGuard`가 INSERT 트랜잭션 안에서 `dbCount < Limit`일 때만 커밋합니다. Redis 상태와 무관하게 성립합니다.

`R01_CouponIssuance_RedisDataLossNoDbGuard.cfg`는 2번이 없으면 Redis 유실만으로 10,001장이 발급된다는 것을 반례로 보여 줍니다.

## R02 회원별 한도

명세: [`spec/R02_PerMemberLimit.tla`](../spec/R02_PerMemberLimit.tla), 기준 모델: [`spec/R02_PerMemberLimit.cfg`](../spec/R02_PerMemberLimit.cfg)

R01에도 있는 이름은 뜻이 같습니다. 다만 R01의 `redisSlots`, `dbSlots`는 (회원, 자리)의 집합이고, R02에서는 회원별 자리 집합입니다. R02에만 있는 이름은 다음과 같습니다.

| R02 명세 | 코드 |
|---|---|
| `dbMemberCount[u]` | `IssuedCouponRepository#countByCouponIdAndMemberId` |
| `DbMemberGuard` | 유니크 제약 `uk_issued_coupon_coupon_member_slot`과 자리 번호 확인(`IssuedCouponWriter#insert`) |
| `ReadSlot(s)`, `WriteSlot(s)` | 모델 전용. 잘못된 설계(`AtomicReserve = FALSE`)의 반례용 |

| 성질 | 확인하는 테스트 |
|---|---|
| `MemberLimit`, `NoDuplicateSlot` | `CouponIssuedConsumerKafkaTest`: 회원당 2장에서 재전달과 중복, 한도를 벗어난 자리. `IssuedCouponRepositoryTest`, `scripts/verify-no-over-issuance.sh` |
| `SlotExclusive` | `ReserveAtomicRedisTest`: 같은 회원이 동시에 200번 요청해도 서로 다른 자리만 한도까지 선점 |

시작한 캠페인이 없거나 자리 번호가 한도를 벗어난 이벤트(`InvalidIssueEventException`)는 명세의 `Messages`에 없는 값입니다. 발급하지 않고 바로 DLT로 보냅니다.

## R03 멱등성

명세: [`spec/R03_Idempotency.tla`](../spec/R03_Idempotency.tla), 기준 모델: [`spec/R03_Idempotency.cfg`](../spec/R03_Idempotency.cfg)

R01, R02에도 있는 이름은 뜻이 같습니다. 다만 R03의 액션, `Messages`, `redisSlots`, `dbSlots`에는 요청 ID가 더해지고, `redisSlots`는 재사용 여부(`replayed`)도 가집니다. 코드는 Redis Hash의 값에 둘을 함께 저장합니다(`0:요청ID`, 재사용된 뒤 `1:요청ID`). R03에만 있는 이름은 다음과 같습니다.

| R03 명세 | 코드 |
|---|---|
| `RequestIds` | 요청 본문 `requestId` (`IssueRequest#requestId`), `CouponIssuedEvent#requestId` |
| `reqId`, `replaying` | `IssueProcess.reqId`, `IssueProcess.replaying` |
| `ReplayByRequestId = TRUE` | `CouponReservationRepository#reserveAtomic` → `ReserveResult.REPLAYED` |
| `CompensateReplayed = FALSE` | `CouponReservationRepository#publishFailCompensate`, `IssueProcess#mayBePublished` |
| `DbRequestGuard = TRUE` | 유니크 제약 `uk_issued_coupon_coupon_member_request` |
| `requests`, `MaxRequests`, `NoRequest` | 모델 전용 |

| 성질 | 확인하는 테스트 |
|---|---|
| `OneIssuePerRequest` | `CouponIssuedConsumerKafkaTest`: 같은 요청이 다른 자리로 온 경우. `IssuedCouponRepositoryTest`, `ConsumeAndInsertTest`, `scripts/verify-no-over-issuance.sh` |
| `OneReservationPerRequest` | `ReserveAtomicRedisTest`: 같은 요청을 동시에 200번 보내도 한 자리만 선점. `CouponIssueServiceTest` |
| `TopicOnlyReserved` | `ReserveAtomicRedisTest`, `CouponIssueServiceTest`: 재사용된 자리는 보상하지 않음 |

## R04 원자성

명세: [`spec/R04_Atomicity.tla`](../spec/R04_Atomicity.tla), 기준 모델: [`spec/R04_Atomicity.cfg`](../spec/R04_Atomicity.cfg)

R01의 `ConsumeAndInsert` 한 스텝을 SQL 문장과 커밋으로 나눈 명세입니다. `dbCount`는 차감된 수량(`campaign.issued`), `dbSlots`는 생성된 쿠폰(`issued_coupon`)입니다.

| R04 명세 | 코드 |
|---|---|
| `InsertCoupon(c, e)` | `IssuedCouponWriter#insertCoupon` |
| `TakeQuantity(c)` | `CampaignRepository#incrementIfAvailable` |
| `CommitIssue(c)` | `IssuedCouponWriter#insert`가 정상적으로 끝날 때의 커밋 |
| `CommitOffset(c)` | `CouponIssuedConsumer#commitOffset` |
| `DeadLetter(c)`, `deadLetters` | `KafkaConsumerConfig#couponErrorHandler`, 토픽 `coupon-issued.DLT` |
| `IssueFail(c)` | 모델 전용. SQL 오류나 컨슈머 종료. DB가 롤백하고 Kafka가 다시 전달합니다 |
| `IssueEvents`, `Consumers` | `CouponIssuedEvent`, `CouponIssuedConsumer`를 실행하는 컨슈머 |
| `SingleTransaction = TRUE` | `IssuedCouponWriter#insert`의 `@Transactional` |
| `RollbackOnReject = TRUE` | `DbLimitReachedException`이 `insert` 밖으로 나가 롤백 |
| `txPc`, `txEvent`, `txCoupon`, `txQuantity`, `pending`, `NoEvent` | 모델 전용. DB 세션과 Kafka의 내부 상태입니다 |

| 성질 | 확인하는 테스트 |
|---|---|
| `QuantityMatchesCoupons` | `IssueAtomicityTest`: 단계별 실패, 동시 처리 중 관찰. `scripts/verify-no-over-issuance.sh` |
| `IssueAllOrNothing` | `IssueAtomicityTest`: 수량 차감 실패, 커밋 직전 실패 뒤 재전달 |
| `EveryEventAccountedFor` | `CouponIssuedConsumerKafkaTest`: 계속 실패한 메시지는 DLT에 남음 |

Redis의 선점 수량(`redisCount`)은 R04의 대상이 아닙니다. Redis와 DB는 한 트랜잭션으로 묶을 수 없어서, 선점만 남고 쿠폰이 없는 경우가 생길 수 있습니다. 이 경우는 R04.5가 다룹니다.

## R04.5 선점 복구

명세: [`spec/R04_5_ReservationRecovery.tla`](../spec/R04_5_ReservationRecovery.tla), 기준 모델: [`spec/R04_5_ReservationRecovery.cfg`](../spec/R04_5_ReservationRecovery.cfg)

R03의 요청 처리에 미확인 목록과 복구 작업을 더한 명세입니다. `topic`은 순서가 있는 로그 대신 발행된 이벤트의 집합으로 단순화했습니다.

| R04.5 명세 | 코드 |
|---|---|
| `redisPending` | Redis Sorted Set `coupon:{id}:pending`, 원소는 `slot:userId`, 점수는 선점하거나 마지막으로 고른 시각. 요청 ID는 `redisSlots`에서 읽습니다 |
| `ReserveAtomic(s)`, `PublishFailCompensate(s)` | `reserve_atomic.lua`가 목록에 넣고, `publish_fail_compensate.lua`가 선점과 함께 뺍니다 |
| `SettleReservation(s)` | `CouponIssueService#settleReservation` + `scripts/settle_pending.lua` |
| `ClaimPending(c)` | `CouponReservationRepository#claimPending` + `scripts/claim_pending.lua` |
| `RepublishPending(c)`, `recMsg` | `PendingReservationReconciler#republishPending` |
| `SettlePending(c)` | `CouponReservationRepository#settlePending` + `scripts/settle_pending.lua` |
| `RecoverFail(c)` | 모델 전용. 발행 실패나 복구 작업의 종료. 다음 번에 다시 고릅니다 |
| `Reconcilers`, `RecoverPending = TRUE` | coupon-api 인스턴스마다 도는 `PendingReservationReconciler#recover` (`coupon.recovery.interval`) |
| `MarkOnClaim = TRUE` | `claim_pending.lua`가 자리를 `1:요청ID`로 바꿈 |
| `SettleAfterAck = TRUE` | `PublishOutcome.ACKED` 뒤에만 `settlePending` 호출 |
| `recPc`, `NoMessage` | 모델 전용 |

명세의 `ClaimPending`은 언제든 고를 수 있지만, 구현은 `coupon.recovery.min-age`가 지난 것만 고릅니다. 명세가 더 넓은 경우를 검증했으므로 이 값이 짧아도 안전하고, 중복 발행만 늘어납니다.

| 성질 | 확인하는 테스트 |
|---|---|
| `NoStrandedReservation`, `PendingOnlyReserved` | `ReserveAtomicRedisTest`, `CouponIssueServiceTest`, `PendingReservationReconcilerTest` |
| `TopicOnlyReserved` | `ReserveAtomicRedisTest`: 복구 작업이 고른 자리는 보상하지 않음 |
| `ReservationsSettle` | `PendingReservationReconcilerTest`, `scripts/verify-reservation-recovery.sh` |

## R05 발급 자격 검증

명세: [`spec/R05_Eligibility.tla`](../spec/R05_Eligibility.tla), 기준 모델: [`spec/R05_Eligibility.cfg`](../spec/R05_Eligibility.cfg)

| R05 명세 | 코드 |
|---|---|
| `Grades` | `MemberGrade` (`BASIC`, `SILVER`, `GOLD`, `VIP`) |
| `EligibleGrades` | `campaign.eligible_grades`. 원본은 coupon-consumer이고 coupon-api는 `CampaignClient`로 읽습니다. 시작한 뒤에는 `CampaignRepository#changeEligibleGradesIfNotStarted`가 변경을 막습니다 |
| `grade` | member-api의 `member.grade` (`Member`). `NoGrade`는 회원이 아닌 경우이고 Java에서는 `Optional.empty()`입니다 |
| `ChangeGrade(u, g)` | `MemberService#changeGrade` |
| `CheckEligibility(s)`, `EligibilityCheck = TRUE` | `CouponIssueService#checkEligibility`. `pc`의 `checkMember` 단계에서 `CheckMember`와 같은 응답으로 판정합니다 |
| `eligible` | `IssueProcess.eligible` |
| `ReserveAtomic(s)`, `ReplayIneligible = TRUE` | `reserve_atomic.lua`가 같은 요청 ID의 선점을 먼저 찾고, 없을 때만 자격을 봅니다 |
| `RepublishPending(r)` | `PendingReservationReconciler`. R04.5의 고르기와 발행을 한 단계로 합쳤고, 자격을 다시 묻지 않습니다 |
| `approved`, `falseRejection`, `gradeChanges`, `MaxGradeChanges` | 모델 전용 |

명세에서는 회원이 아닌 사용자도 자격이 없는 요청으로 선점 기록까지 확인하지만, 구현은 그 전에 `NOT_MEMBER`로 거절합니다. 탈퇴 기능이 없어서 회원이 아닌 사용자가 선점을 가지고 있을 수 없기 때문입니다. 탈퇴를 추가하면 이 부분도 `NOT_ELIGIBLE`처럼 선점 기록을 확인한 뒤 거절해야 합니다.

| 성질 | 확인하는 테스트 |
|---|---|
| `OnlyEligibleIssued` | `CouponIssueServiceTest`, `MemberApiTest`, `scripts/verify-eligibility.sh` |
| `OnlyEligibleReserved` | `ReserveAtomicRedisTest`, `CouponIssueServiceTest` |
| `NoFalseRejection` | `ReserveAtomicRedisTest`, `CouponIssueServiceTest` |

## R06 기간 검증

명세: [`spec/R06_IssuePeriod.tla`](../spec/R06_IssuePeriod.tla), 기준 모델: [`spec/R06_IssuePeriod.cfg`](../spec/R06_IssuePeriod.cfg)

| R06 명세 | 코드 |
|---|---|
| `OpensAt`, `ClosesAt` | `IssuePeriod`. 원본은 coupon-consumer의 `campaign.opens_at`, `closes_at`이고 coupon-api는 `CampaignClient`로 읽습니다. 시작한 뒤에는 `CampaignRepository#changePeriodIfNotStarted`가 변경을 막습니다. `null`이면 그쪽 제한이 없습니다 |
| `now`, `Tick` | 모델 전용. Redis 시계이고 `reserve_atomic.lua`가 `TIME`으로 읽습니다 |
| `ReserveAtomic(s)`, `PeriodCheck = "atReserve"` | `CouponReservationRepository#reserveAtomic` + `reserve_atomic.lua`. 기간 전이면 `NOT_OPEN`, 끝났으면 `CLOSED` |
| `ReplayOutsidePeriod = TRUE` | `reserve_atomic.lua`가 같은 요청 ID의 선점을 먼저 찾고, 없을 때만 기간을 봅니다 |
| `CheckPeriodEarly(s)` | 모델 전용. 잘못된 설계(`PeriodCheck = "beforeReserve"`)의 반례용 |
| `RepublishPending(r)` | `PendingReservationReconciler`. 기간을 확인하지 않습니다 |
| `reservedAt`, `falseRejection`, `MaxTime` | 모델 전용 |

| 성질 | 확인하는 테스트 |
|---|---|
| `NewReservationInPeriod` | `ReserveAtomicRedisTest`: 기간의 경계, 종료 시각에 걸친 동시 요청 |
| `IssuedReservedInPeriod` | `CouponIssueServiceTest`, `scripts/verify-issue-period.sh` |
| `NoFalseRejection` | `ReserveAtomicRedisTest`: 종료 뒤의 재시도와 복구 |

## R07 캠페인 상태 검증

명세: [`spec/R07_CampaignState.tla`](../spec/R07_CampaignState.tla), 기준 모델: [`spec/R07_CampaignState.cfg`](../spec/R07_CampaignState.cfg)

| R07 명세 | 코드 |
|---|---|
| `campaignState`, `stoppedAt` | coupon-consumer의 `campaign.state`, `stopped_at`. 명세의 `"active"`, `"paused"`, `"ended"`는 `CampaignState` |
| `PauseCampaign`, `ResumeCampaign`, `EndCampaign` | `CampaignService#pause`, `resume`, `end`. 조건 확인과 변경은 `CampaignRepository`의 UPDATE 한 문장 |
| `ConfirmStop`, `WaitForLease = TRUE` | `CampaignStopper#confirmStop`. `state-lease + stop-margin`만큼 기다린 뒤 응답합니다 |
| `Lease` | `coupon.campaign.state-lease`. coupon-api는 캠페인 응답의 `stateLeaseMs`로 받습니다 |
| `BeginRenew(s)`, `readFrom` | `RedisClock#nowMillis`. 상태를 읽기 전에 부릅니다 |
| `ReadState(s)`, `answer` | `CampaignController#get`과 그 HTTP 응답 |
| `ReceiveState(s)`, `lease`, `LeaseFromReadStart = TRUE` | `CampaignClient#read`, `leases`. 서버(`s`)마다가 아니라 프로세스마다 하나를 나눠 씁니다. 만료를 Lua가 확인하므로 나눠 써도 안전합니다 |
| `ReserveAtomic(s)`, `StateCheck = "lease"` | `reserve_atomic.lua`. 만료됐으면 `LEASE_EXPIRED`를 돌려주고 `CouponIssueService`가 다시 읽습니다 |
| `ReplayWhenStopped = TRUE` | `reserve_atomic.lua`가 같은 요청 ID의 선점을 먼저 찾습니다 |
| `stopConfirmed`, `reservedOpen`, `reservedStopped`, `stateChanges`, `MaxStateChanges` | 모델 전용 |

| 성질 | 확인하는 테스트 |
|---|---|
| `NoReservationAfterStop` | `ReserveAtomicRedisTest`, `CampaignClientTest`, `CouponIssueServiceTest`, `CampaignStopperTest`, `scripts/verify-campaign-state.sh` |
| `IssuedReservedBeforeStop` | `CouponIssueServiceTest`, `scripts/verify-campaign-state.sh` |
| `NoFalseRejection` | `ReserveAtomicRedisTest`: 멈춘 뒤의 재시도와 복구 |
| `EndedIsFinal` | `CampaignServiceTest` |

## R08 장애 복구 (응답 유실)

명세: [`spec/R08_LostResponse.tla`](../spec/R08_LostResponse.tla), 기준 모델: [`spec/R08_LostResponse.cfg`](../spec/R08_LostResponse.cfg)

| R08 명세 | 코드 |
|---|---|
| `outcome[s]`, `Decide` | `CouponIssueService#issue`의 결과. `"rejected"`는 매진, 회원별 한도, 자격, 기간, 상태에 따른 거절을 하나로 줄인 것 |
| `LookupResult(s)`, `LookupBy = "request"` | `IssuedResultClient#isIssued` → `IssuedCouponController#issued` |
| `LookupFail(s)`, `UnavailableOnLookupFail = TRUE` | `CouponIssueService#existingResultOr`. `ResultUnavailableException`은 503 |
| `ServerCrash(s)` | 처리 도중의 장애. member-api나 Redis 장애로 끝날 때도 `issue`가 DB를 확인해 발급된 요청이면 `ISSUED`로 답합니다 |
| `open`, `CloseCampaign`, `Answer(s)`, `issuedBefore`, `lookupFailed` | 모델 전용 |

| 성질 | 확인하는 테스트 |
|---|---|
| `ExistingResultReturned` | `CouponIssueServiceTest`, `scripts/verify-lost-response.sh` |
| `IssuedNeverDenied` | `CouponIssueServiceTest`, `IssuedResultClientTest` |
| `IssuedAnswerTrue` | `CouponIssueServiceTest`, `scripts/verify-lost-response.sh` |

## R09 메시지 중복 처리

명세: [`spec/R09_DuplicateConsumption.tla`](../spec/R09_DuplicateConsumption.tla), 기준 모델: [`spec/R09_DuplicateConsumption.cfg`](../spec/R09_DuplicateConsumption.cfg)

| R09 명세 | 코드 |
|---|---|
| `ReceiveMessage(c)` | `CouponIssuedConsumer#onMessage` |
| `ConsumeAndInsert(c)`, `Dedup = "constraint"` | `CouponIssuedConsumer#consumeAndInsert` → `IssuedCouponWriter#insert`. 중복 판정은 `issued_coupon`의 유니크 제약 두 개 |
| `DuplicateBy = "request"` | 같은 요청이면 `DUPLICATE_IGNORED` |
| `SlotConflict = "reassign"`, `FreeSlots(u)` | `IssuedCouponWriter#findFreeSlot`. 자리만 겹치면 빈 자리에 다시 넣고, 없으면 `REJECTED_BY_MEMBER_LIMIT` |
| `CommitOffset(c)`, `CommitAfterProcess = TRUE` | `CouponIssuedConsumer#commitOffset` |
| `ConsumerCrash(c)`, `RewindOffset` | 모델 전용. 컨슈머 종료, 오프셋 유실이나 되감기 |
| `dbRows` | `issued_coupon`의 행. 중복 발급을 셀 수 있도록 `dbSlots`를 행 수로 바꾼 것 |
| `workerPc`, `workerPos`, `memory`, `seenOffsets`, `duplicates`, `rejected`, `rewinds` | 모델 전용 |

| 성질 | 확인하는 테스트 |
|---|---|
| `OneIssuePerRequest`, `QuantityMatchesCoupons` | `CouponIssuedConsumerKafkaTest`: 같은 이벤트의 동시 처리, 오프셋 되감기. `scripts/verify-duplicate-consumption.sh` |
| `DuplicateMeansIssued`, `RejectedOnlyAtLimit` | `ConsumeAndInsertTest`, `CouponIssuedConsumerKafkaTest`: 같은 자리로 온 다른 요청(순서대로, 동시에). `scripts/verify-duplicate-consumption.sh`의 Redis 유실 단계 |
| `EveryMessageHandled` | `CouponIssuedConsumerKafkaTest`: 오프셋 되감기 |

R01 ~ R08 명세는 자리가 겹친 메시지를 버리는 것으로 둡니다. 구현은 R09를 따라 빈 자리에 넣습니다. 자리 충돌은 Redis가 데이터를 잃은 뒤에만 생기고, 이때도 회원별 한도와 총 한도가 지켜지는 것은 R09가 확인합니다.

## R10 이벤트 발행 정합성

명세: [`spec/R10_EventConsistency.tla`](../spec/R10_EventConsistency.tla), 기준 모델: [`spec/R10_EventConsistency.cfg`](../spec/R10_EventConsistency.cfg)

| R10 명세 | 코드 |
|---|---|
| `outbox` | `issued_event_outbox` 테이블(`OutboxEntry`). 쿠폰의 id만 둡니다 |
| `issuedEvents` | `coupon-issue-confirmed` 토픽, `CouponIssueConfirmedEvent` |
| `ConsumeAndInsert(c)`, `EventSource = "outbox"` | `IssuedCouponWriter#insert`. 쿠폰, 수량, outbox를 한 트랜잭션에 저장 |
| `ReadOutbox(r, e)` | `IssuedEventRelay#relayBatch` → `OutboxRepository#lockNext`(SKIP LOCKED) |
| `SendEvent(r)` | `IssuedEventRelay#sendEvents` |
| `RemoveSent(r)`, `RemoveAfterAck = TRUE` | `IssuedEventRelay#removeSent` |
| `SendFail(r)`, `RelayCrash(r)`, `ConsumerCrash(c)` | 모델 전용. 발행 실패, 프로세스 종료 |
| `AnnounceDirect(c)` | 모델 전용. 잘못된 설계 |

| 성질 | 확인하는 테스트 |
|---|---|
| `EventHasCoupon`, `ConsistentWhenDrained` | `IssuedEventRelayTest`, `scripts/verify-event-consistency.sh` |
| `CouponHasEvent` | `IssueAtomicityTest`: 롤백되면 outbox에도 남지 않음. `IssuedEventRelayTest`: 발행 실패, 지우기 전 종료 |
| `EveryCouponAnnounced` | `IssuedEventRelayTest`: 실패한 이벤트가 다음 번에 나감 |
