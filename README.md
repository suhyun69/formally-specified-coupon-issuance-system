# 형식 명세 기반 선착순 쿠폰 발급 시스템

"1만 장 한도에서 10,001번째 쿠폰은 발급되지 않는다"는 성질을 TLA+로 먼저 명세하고 TLC로 검증했습니다. 그다음 명세의 액션·변수·상수 이름 그대로 구현한 MSA입니다.

- Spring Boot 4.2.1, Java 25, Gradle 9.9.4 (start.spring.io 기본값)
- Redis: 선점 카운터와 회원 Set, Lua 스크립트로 원자 선점
- Kafka: 발급 이벤트 (at-least-once)
- H2: 각 서비스의 DB (로컬용)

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
                                                   (ConsumeAndInsert, CommitOffset)
```

| 모듈 | 포트 | 역할 |
|---|---|---|
| `member-api` | 8081 | 회원 가입, 회원 여부 확인 (명세의 `Members`) |
| `coupon-api` | 8080 | 발급 요청, Redis 선점, Kafka 발행 (명세의 `Servers`) |
| `coupon-consumer` | 8082 | Kafka 소비, DB 저장 (명세의 `coupon-consumer + DB`) |
| `coupon-common` | – | TLA+ 매핑 어노테이션, 이벤트 스키마, 명세 대조 테스트 도구 |

명세와 코드의 대응은 [docs/spec-mapping.md](docs/spec-mapping.md)에 있습니다.

## 명세 검증 (TLC)

```bash
./spec/tlc.sh all
```

| 모델 | 설계 | 결과 |
|---|---|---|
| `CouponIssuance.cfg` | 안전한 설계. 9,997장 발급 시점부터 한도 10,000장까지, 서버 3대, 회원 4명 | 통과 (상태 약 1억 개, 약 11분) |
| `CouponIssuance_FromZero.cfg` | 안전한 설계. 한도 3장으로 0장부터 매진까지 | 통과 (약 12분) |
| `CouponIssuance_NaiveRedis.cfg` | Redis에서 읽고 나서 따로 증가 (GET 후 INCR) | 10,001장 반례 |
| `CouponIssuance_NonIdempotentConsumer.cfg` | 다시 전달된 메시지를 또 INSERT | 10,001장 반례 |
| `CouponIssuance_CompensateOnAmbiguous.cfg` | 발행 타임아웃을 실패로 보고 선점을 되돌림 | 10,001장 반례 |

`./spec/tlc.sh naive`처럼 모델 하나만 실행할 수도 있습니다. 반례 모델 세 개는 각각 1초 안에 끝납니다.

## 구현이 지키는 규칙

명세가 통과한 근거이므로, 코드를 고칠 때도 지켜야 합니다.

1. **Redis 선점은 Lua 스크립트 하나로 처리합니다.** 중복 확인, 한도 확인, 증가가 한 번에 원자적으로 실행됩니다 (`reserve_atomic.lua`).
2. **DB에는 `(coupon_id, member_id)` 유니크 제약을 겁니다.** Kafka가 같은 메시지를 다시 전달해도 한 장만 남습니다.
3. **확실한 실패에서만 선점을 되돌립니다.** Kafka 발행이 확실히 실패했고, 앞서 결과가 불확실한 시도가 한 번도 없었던 경우입니다. 타임아웃처럼 기록 여부를 모르는 실패는 보상하지 않고 다시 발행합니다. 재시도를 다 써도 결과를 모르면 선점을 유지한 채 `PUBLISH_PENDING`으로 끝냅니다. 이때 쿠폰은 덜 발급될 수는 있어도 더 발급되지는 않습니다.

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
./gradlew :member-api:bootRun --args='--member.seed.count=10500'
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

## API

| 메서드 | 경로 | 설명 |
|---|---|---|
| POST | `:8081/api/members` | `{"memberId","name"}` 회원 가입 |
| GET | `:8081/api/members/{userId}/membership` | 회원 여부 |
| POST | `:8080/api/coupons/{couponId}/issue` | `{"userId"}` 발급 요청. 결과는 `ISSUED`, `PUBLISH_PENDING`, `NOT_MEMBER`, `DUPLICATE`, `SOLD_OUT`, `FAILED` 중 하나 |
| GET | `:8080/api/coupons/{couponId}/reservation` | `limit`, `redisCount`, `redisUsers` |
| GET | `:8082/api/issued-coupons/{couponId}/count` | `dbCount` |
