# TLA+ 명세 ↔ 코드 대응표

명세: [`spec/CouponIssuance.tla`](../spec/CouponIssuance.tla), 기준 모델: [`spec/CouponIssuance.cfg`](../spec/CouponIssuance.cfg)

코드에서는 `@TlaAction`, `@TlaVariable`, `@TlaConstant`, `@TlaInvariant` 어노테이션으로 이 대응을 표시합니다. 이 문서 내용은 테스트로도 검사합니다.

- **`TlaMappingCoverageTest`(coupon-common):** 명세의 모든 이름이 어느 모듈에 배정됐는지, 아니면 "모델 전용"으로 분류됐는지 확인합니다. 명세에 이름이 추가되면 이 테스트가 실패합니다.
- **`*SpecConformanceTest`(각 모듈):** 어노테이션에 붙은 이름이 명세에 실제로 있는지, 그리고 모듈이 맡은 이름이 코드에 빠짐없이 붙어 있는지 확인합니다.

대응표의 원본은 [`TlaMapping.java`](../coupon-common/src/testFixtures/java/com/coupon/common/tla/conformance/TlaMapping.java)입니다.

## 액션 (`Next`의 갈래)

| 명세 액션 | 모듈 | 코드 |
|---|---|---|
| `Request(s, u)` | coupon-api | `CouponIssueController#request`, `IssueProcess.request` |
| `CheckMember(s)` | coupon-api → member-api | `MemberClient#checkMember` → `MemberController#membership`, `MemberService#isMember` |
| `ReserveAtomic(s)` | coupon-api | `CouponReservationRepository#reserveAtomic` + `scripts/reserve_atomic.lua` |
| `Publish(s)` | coupon-api | `CouponEventPublisher#publish` → `PublishOutcome.ACKED` |
| `PublishFailCompensate(s)` | coupon-api | `CouponIssueService#publishFailCompensate`, `CouponReservationRepository#publishFailCompensate` + `scripts/publish_fail_compensate.lua` |
| `PublishAmbiguousFailure(s)` | coupon-api | `CouponIssueService#publishAmbiguousFailure`, `IssueProcess#recordAmbiguousFailure` |
| `PublishGiveUp(s)` | coupon-api | `CouponIssueService#publishGiveUp` |
| `ConsumeAndInsert` | coupon-consumer | `CouponIssuedConsumer#consumeAndInsert`, `IssuedCouponWriter#insert` |
| `CommitOffset` | coupon-consumer | `CouponIssuedConsumer#commitOffset` (`Acknowledgment#acknowledge`) |
| `ReadStock(s)`, `WriteStock(s)` | 모델 전용 | 잘못된 설계(`AtomicReserve = FALSE`)의 반례용 |
| `PublishAmbiguousFailureCompensate(s)` | 모델 전용 | 잘못된 설계(`CompensateOnAmbiguousFailure = TRUE`)의 반례용 |
| `ServerCrash(s)` | 모델 전용 | coupon-api 프로세스 종료. 외부 시스템 오류로 요청이 끝나는 경우(`CouponApiExceptionHandler`)도 효과가 같습니다 |
| `ConsumerCrash` | 모델 전용 | 커밋 전 컨슈머 종료. 리스너가 예외를 던지면 `DefaultErrorHandler`가 같은 메시지를 다시 전달합니다 |

### 발행 결과별 갈래 (`CouponIssueService#publishUntilDone`)

| `PublishOutcome` | `publishAttempts[s]` | 명세 액션 | 응답 |
|---|---|---|---|
| `ACKED` | 상관없음 | `Publish` | `ISSUED` (202) |
| `DEFINITE_FAILURE` | `= 0` | `PublishFailCompensate` | `FAILED` (503) |
| `DEFINITE_FAILURE` | `> 0` | `PublishGiveUp` | `PUBLISH_PENDING` (202) |
| `AMBIGUOUS_FAILURE` | `< MaxPublishAttempts` | `PublishAmbiguousFailure` 뒤 재발행 | – |
| (시도 전) | `= MaxPublishAttempts` | `PublishGiveUp` | `PUBLISH_PENDING` (202) |

`DEFINITE_FAILURE`이면서 `publishAttempts > 0`인 경우는 TLC가 `TopicOnlyReserved` 위반으로 찾아낸 경우입니다. 앞선 불확실한 시도에서 메시지가 이미 기록됐을 수 있으므로 보상하면 안 됩니다.

## 변수

| 명세 변수 | 모듈 | 코드 |
|---|---|---|
| `pc` | coupon-api | `IssueProcess.pc` (`Phase`: `idle`, `checkMember`, `reserve`, `publish`) |
| `req` | coupon-api | `IssueProcess.req` (`NoUser`이면 `null`) |
| `publishAttempts` | coupon-api | `IssueProcess.publishAttempts` |
| `redisCount` | coupon-api | Redis 키 `coupon:{id}:count` (`CouponReservationRepository#redisCountKey`, `#redisCount`) |
| `redisUsers` | coupon-api | Redis 키 `coupon:{id}:users` (`#redisUsersKey`, `#redisUsersSize`) |
| `topic` | common | Kafka 토픽 `coupon-issued` (`CouponTopics.COUPON_ISSUED`), 원소는 `CouponIssuedEvent` |
| `offset` | coupon-consumer | 컨슈머 그룹 `coupon-consumer`의 커밋 오프셋 (`Acknowledgment`) |
| `redeliveries` | coupon-consumer | `KafkaHeaders.DELIVERY_ATTEMPT` |
| `dbCount` | coupon-consumer | `IssuedCouponRepository#countByCouponId` |
| `dbUsers` | coupon-consumer | 테이블 `issued_coupon` (`IssuedCoupon`), `#existsByCouponIdAndMemberId` |
| `seenCount`, `seenDup` | 모델 전용 | 잘못된 설계(`ReadStock`/`WriteStock`) 전용 |
| `inFlight` | 모델 전용 | INSERT 후 오프셋 커밋 전 구간. Kafka 컨슈머 내부 상태입니다 |

## 상수

| 명세 상수 | cfg 값 | 코드 / 설정 |
|---|---|---|
| `Limit` | 10000 | `coupon.limit` (`CouponProperties#limit`) |
| `Users` | 모델 값 | 요청 본문 `userId` (`IssueRequest#userId`) |
| `Members` | 모델 값 | member-api의 `member` 테이블 (`Member`) |
| `Servers` | 모델 값 | `CouponIssueService`를 동시에 실행하는 coupon-api 인스턴스와 요청 스레드 |
| `MaxPublishAttempts` | 2 (운영 3) | `coupon.publish.max-attempts` |
| `MaxRedelivery` | 2 (운영 5) | `coupon.consumer.max-redelivery` |
| `AtomicReserve` | `TRUE` | `CouponReservationRepository` (Lua 원자 선점) |
| `IdempotentConsumer` | `TRUE` | `IssuedCoupon`의 유니크 제약 `uk_issued_coupon_coupon_member` |
| `CompensateOnAmbiguousFailure` | `FALSE` | `CouponEventPublisher#classify` (모르면 불확실한 실패로 분류) |
| `InitialIssued` | 9997 | 모델 전용. 모델 검사를 한도 근처에서 시작하기 위한 값이고, 운영에서는 0입니다 |
| `NoUser` | 모델 값 | 모델 전용. Java에서는 `null`입니다 |

명세는 쿠폰 한 종을 다룹니다. 구현은 `couponId`별로 Redis 키, Kafka 파티션 키, DB 행을 나누므로 쿠폰마다 명세의 인스턴스가 하나씩 있는 구조입니다.

## 불변식과 성질

| 명세 | 확인하는 테스트 |
|---|---|
| `NoOverIssuance` | `CouponIssuedConsumerKafkaTest` (내장 Kafka + H2), `scripts/verify-no-over-issuance.sh` (실제 시스템) |
| `RedisNoOverReserve` | `ReserveAtomicRedisTest`: 실제 Redis에 회원 10,500명이 동시에 요청 |
| `RedisConsistent` | `ReserveAtomicRedisTest`, `CouponIssueServiceTest` |
| `NoDuplicateIssuance` | `IssuedCouponRepositoryTest`, `ConsumeAndInsertTest`, `CouponIssuedConsumerKafkaTest` |
| `IssuedOnlyIfReserved` | `CouponIssueServiceTest` |
| `TopicOnlyReserved` | `CouponIssueServiceTest` |
| `OnlyMembersIssued` | `CouponIssueServiceTest`, `MemberApiTest` |
| `IssuedMonotonic` | `CouponIssuedConsumerKafkaTest`. 발급 기록을 지우거나 고치는 코드 경로가 없습니다 |
| `TypeOK` | 모델 전용. Java 타입 시스템이 보장합니다 |

`NoOverIssuance`는 다음 세 성질이 합쳐져 성립합니다.

- `dbCount = Cardinality(dbUsers)`: `NoDuplicateIssuance`
- `dbUsers ⊆ topic의 회원 ⊆ redisUsers`: `IssuedOnlyIfReserved`, `TopicOnlyReserved`
- `Cardinality(redisUsers) ≤ Limit`: `RedisNoOverReserve`, `RedisConsistent`
