# 형식 명세 기반 선착순 쿠폰 발급 시스템

"1만 장 한도에서 10,001번째 쿠폰은 발급되지 않는다"는 성질을 TLA+로 먼저 명세하고 TLC로 검증했습니다. 그다음 명세의 액션·변수·상수 이름 그대로 구현한 MSA입니다.

- Spring Boot 4.2.1, Java 25, Gradle 9.9.4 (start.spring.io 기본값)
- Redis: 선점 카운터와 회원 Set, Lua 스크립트로 원자 선점
- Kafka: 발급 이벤트 (at-least-once)
- DB: 발급 기록과 쿠폰별 한도(`coupon_stock`). 한도의 최종 방어선입니다. 로컬에서는 H2를 씁니다

```
client ──POST /api/coupons/{id}/issue──▶ coupon-api ──GET membership──▶ member-api
                                            │  (Request, CheckMember)
                                            │
                                            ├─ Redis Lua ── ReserveAtomic / PublishFailCompensate
                                            │
                                            └─ Kafka coupon-issued ── Publish / PublishAmbiguousFailure / PublishGiveUp
                                                         │
                                                         ▼
                                                 coupon-consumer ── issued_coupon (unique coupon_id, member_id)
                                                   (ConsumeAndInsert,  + coupon_stock (issued < issue_limit 일 때만 +1)
                                                    CommitOffset)
```

| 모듈 | 포트 | 역할 |
|---|---|---|
| `member-api` | 8081 | 회원 가입, 회원 여부 확인 (명세의 `Members`) |
| `coupon-api` | 8080 | 발급 요청, Redis 선점, Kafka 발행 (명세의 `Servers`) |
| `coupon-consumer` | 8082 | Kafka 소비, DB 저장과 DB 한도 확인 (명세의 `coupon-consumer + DB`) |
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

### R01 총 발급 한도

| 모델 | 설계 | 결과 |
|---|---|---|
| `R01_CouponIssuance.cfg` | 안전한 설계. 9,997장 발급 시점부터 한도 10,000장까지, 서버 3대, 회원 4명 | 통과 (약 1분) |
| `R01_CouponIssuance_FromZero.cfg` | 안전한 설계. 한도 3장으로 0장부터 매진까지 | 통과 (약 1분) |
| `R01_CouponIssuance_NaiveRedis.cfg` | Redis에서 읽고 나서 따로 증가 (GET 후 INCR) | 10,001장 반례 |
| `R01_CouponIssuance_NonIdempotentConsumer.cfg` | 다시 전달된 메시지를 또 INSERT | 10,001장 반례 |
| `R01_CouponIssuance_CompensateOnAmbiguous.cfg` | 발행 타임아웃을 실패로 보고 선점을 되돌림 | 10,001장 반례 |
| `R01_CouponIssuance_RedisDataLoss.cfg` | 안전한 설계 + Redis 데이터 유실 장애 | 통과 (약 10초) |
| `R01_CouponIssuance_RedisDataLossNoDbGuard.cfg` | Redis 데이터 유실 + DB 한도 확인 없음 | 10,001장 반례 |

`./spec/tlc.sh naive`처럼 모델 하나만 실행할 수도 있습니다. 반례 모델은 각각 1초 안에 끝납니다.

안전한 설계 모델 세 개는 대칭 축소(`SYMMETRY Symmetry`)를 씁니다. 서버끼리, 회원끼리 이름만 바꾼 상태를 하나로 보는 방식으로, 메인 모델의 상태 수가 약 1억 개에서 84만 개로 줄었습니다. 이 축소는 명세가 서버와 회원을 대칭으로 다룰 때만 쓸 수 있습니다. 특정 서버나 회원을 따로 다루는 조건을 명세에 넣으면 cfg에서 `SYMMETRY`를 빼야 합니다.

반례 모델 중 Redis 단계의 결함을 보이는 세 개(`NaiveRedis`, `NonIdempotentConsumer`, `CompensateOnAmbiguous`)는 그 결함만 드러나도록 DB 한도 확인을 끄고 검사합니다.

### R02 회원별 한도

| 모델 | 설계 | 결과 |
|---|---|---|
| `R02_PerMemberLimit.cfg` | 안전한 설계. 회원당 1장(현재 구현), 회원 2명, 서버 3대 | 통과 |
| `R02_PerMemberLimit_Multi.cfg` | 안전한 설계. 회원당 2장, 한 회원이 서버 3대에 동시 요청 | 통과 |
| `R02_PerMemberLimit_RedisDataLoss.cfg` | 안전한 설계 + Redis 데이터 유실 장애 | 통과 |
| `R02_PerMemberLimit_NaiveRedis.cfg` | 회원의 수령 여부를 읽고 나서 따로 기록 | 한 회원에게 2장 반례 |
| `R02_PerMemberLimit_NonIdempotentConsumer.cfg` | 다시 전달된 메시지를 또 INSERT | 한 회원에게 2장 반례 |
| `R02_PerMemberLimit_RedisDataLossNoDbGuard.cfg` | Redis 데이터 유실 + DB 유니크 제약 없음 | 한 회원에게 2장 반례 |

R02만 실행하려면 `./spec/tlc.sh r02`를 씁니다. 모델마다 몇 초 안에 끝납니다. 반례 모델은 해당 결함만 드러나도록 DB 유니크 제약을 끄고 검사합니다.

구현의 회원별 한도는 1장입니다. 명세는 회원당 N장까지 다루지만, N을 2 이상으로 운영하려면 이벤트와 유니크 제약에 자리 번호(slot)를 추가하고 R01도 자리 단위로 넓혀야 합니다.

## 구현이 지키는 규칙

명세가 통과한 근거이므로, 코드를 고칠 때도 지켜야 합니다.

1. **Redis 선점은 Lua 스크립트 하나로 처리합니다.** 중복 확인, 한도 확인, 증가가 한 번에 원자적으로 실행됩니다 (`reserve_atomic.lua`). 보상(`publish_fail_compensate.lua`)은 `SREM`이 실제로 지웠을 때만 카운터를 줄입니다.
2. **DB에는 `(coupon_id, member_id)` 유니크 제약을 겁니다.** Kafka가 같은 메시지를 다시 전달해도 한 장만 남습니다.
3. **DB도 한도를 확인합니다.** 발급 INSERT와 같은 트랜잭션에서 `coupon_stock.issued < issue_limit`일 때만 1을 올리고, 아니면 롤백합니다. Redis가 데이터를 잃어도 DB가 10,001번째를 거절합니다.
4. **확실한 실패에서만 선점을 되돌립니다.** Kafka 발행이 확실히 실패했고, 앞서 결과가 불확실한 시도가 한 번도 없었던 경우입니다. 타임아웃처럼 기록 여부를 모르는 실패는 보상하지 않고 다시 발행합니다. 재시도를 다 써도 결과를 모르면 선점을 유지한 채 `PUBLISH_PENDING`으로 끝냅니다. 이때 쿠폰은 덜 발급될 수는 있어도 더 발급되지는 않습니다.

## 테스트

```bash
./gradlew test
```

- 명세 대조 테스트는 코드의 이름이 명세와 어긋나면 실패합니다.
- `ReserveAtomicRedisTest`는 Testcontainers로 실제 Redis를 띄우고, 회원 10,500명이 동시에 요청하는 상황을 검사합니다. Docker가 없으면 건너뜁니다.
- `CouponIssuedConsumerKafkaTest`는 내장 Kafka에서 재전달과 중복 메시지를 검사합니다.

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

검증 스크립트는 회원 10,500명의 요청과 중복 요청 500건을 동시에 보냅니다. 그런 다음 `dbCount ≤ Limit`, `redisCount ≤ Limit`, `redisCount = redisUsers`가 성립하는지, 중복 요청이 발급되지 않았는지 확인합니다.

Redis 유실까지 확인하려면 다음처럼 실행합니다. 1차 요청 뒤 이 쿠폰의 Redis 키를 지우고 새 회원 1,500명이 더 요청하게 합니다. Redis는 이들을 모두 통과시키지만 DB 한도 확인이 막아야 합니다.

```bash
REDIS_LOSS_USERS=1500 ./scripts/verify-no-over-issuance.sh
```

## API

| 메서드 | 경로 | 설명 |
|---|---|---|
| POST | `:8081/api/members` | `{"memberId","name"}` 회원 가입 |
| GET | `:8081/api/members/{userId}/membership` | 회원 여부 |
| POST | `:8080/api/coupons/{couponId}/issue` | `{"userId"}` 발급 요청. 결과는 `ISSUED`, `PUBLISH_PENDING`, `NOT_MEMBER`, `DUPLICATE`, `SOLD_OUT`, `FAILED` 중 하나 |
| GET | `:8080/api/coupons/{couponId}/reservation` | `limit`, `redisCount`, `redisUsers` |
| GET | `:8082/api/issued-coupons/{couponId}/count` | `dbCount`, `dbLimit`, `stockIssued` |

## 남은 한계

- 모델 검사는 작은 규모(서버 2~3대, 회원 3~5명)에서 모든 실행 순서를 확인한 것입니다. 모든 규모에 대한 수학적 증명은 아닙니다.
- 명세 대조 테스트는 이름이 일치하는지 확인합니다. 코드의 동작이 명세와 같은지는 단위·통합 테스트로 확인합니다.
- DB 한도는 쿠폰의 첫 이벤트 때 coupon-consumer의 `coupon.limit`으로 정해집니다. coupon-api와 coupon-consumer의 `coupon.limit`이 다르면, 둘 중 작은 값까지만 발급됩니다. 이때 초과 발급은 생기지 않지만 사용자 응답과 실제 발급이 어긋날 수 있습니다.
- DB 한도에서 거절된 회원(`REJECTED_BY_DB_LIMIT`)은 coupon-api에서 `ISSUED` 응답을 받은 상태입니다. 이 사실을 사용자에게 알리는 기능은 아직 없습니다.
