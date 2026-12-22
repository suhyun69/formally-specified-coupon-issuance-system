--------------------------- MODULE R01_CouponIssuance ---------------------------
(***************************************************************************)
(* R01 : 총 발급 한도 보장 - 동시에 여러 회원이 요청해도 총 발급 한도 준수    *)
(*       선착순 쿠폰 발급 시스템 (MSA) 의 초과 발급 방지 명세                 *)
(*                                                                         *)
(*   보장하려는 성질: 1만 장 한도에서 10,001 번째 쿠폰은 절대 발급되지 않는다.   *)
(*                                                                         *)
(* 모델링한 구성 요소                                                        *)
(*   - member-api   : 발급 요청한 사용자가 유효한 회원인지 검증               *)
(*   - coupon-api   : 여러 인스턴스(Servers)가 동시에 요청을 처리             *)
(*   - Redis        : 발급 수량 카운터 + 선점된 (회원, 자리) Set              *)
(*   - Kafka        : 예약 성공 이벤트를 토픽에 발행 (at-least-once)          *)
(*   - coupon-consumer + DB : 토픽을 소비해 실제 발급 레코드를 저장            *)
(*                                                                         *)
(* 캠페인: 캠페인 하나에 쿠폰 한 종이 있고, 이 명세의 인스턴스 하나가 캠페인 하나다. *)
(* 총 한도(Limit)와 회원별 한도(PerMemberLimit)는 캠페인마다 다르다. 진행 중인 캠페인의 *)
(* 한도는 바꿀 수 없으므로 상수로 둔다.                                       *)
(*                                                                         *)
(* 자리(slot): 회원마다 1..PerMemberLimit 번 자리가 있고 발급 한 장이 한 자리를    *)
(* 차지한다. 회원별 한도 자체는 R02_PerMemberLimit.tla 가 자세히 다룬다.          *)
(*                                                                         *)
(* 설계 선택을 상수로 두어 "안전한 설계"와 "흔한 잘못된 설계"를 같은 명세로   *)
(* 검사한다. 잘못된 설계에서는 TLC 가 10,001 장 발급 반례를 찾아야 한다.      *)
(*   AtomicReserve      TRUE : Redis Lua 스크립트로 중복확인+한도확인+증가를  *)
(*                             한 번에 원자적으로 수행                        *)
(*                      FALSE: GET 으로 읽고 나중에 INCR (check-then-act)     *)
(*   IdempotentConsumer TRUE : DB (coupon_id, member_id, slot) 유니크 제약으로 *)
(*                             Kafka 재전달 메시지를 무시                     *)
(*                      FALSE: 재전달될 때마다 INSERT                         *)
(*   CompensateOnAmbiguousFailure                                          *)
(*                      FALSE: 기록 여부가 불확실한 발행 실패(타임아웃)는      *)
(*                             보상하지 않고 재발행                           *)
(*                      TRUE : 불확실한 실패도 실패로 보고 Redis 선점을 보상   *)
(*   DbLimitGuard       TRUE : DB 도 INSERT 트랜잭션 안에서 한도를 다시 확인    *)
(*                             (campaign 조건부 UPDATE). Redis 가 데이터를     *)
(*                             잃어도 DB 가 10,001 번째 INSERT 를 거절한다      *)
(*                      FALSE: DB 는 Redis 를 통과한 이벤트를 그대로 저장      *)
(*                                                                         *)
(* 장애 주입: MaxRedisDataLoss > 0 이면 Redis 가 선점 데이터 일부를 잃는다.     *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, Sequences, TLC

CONSTANTS
    Limit,              \* 캠페인의 총 발급 한도
    PerMemberLimit,     \* 캠페인의 회원별 한도
    InitialIssued,      \* 모델 시작 시점에 이미(다른 회원에게) 발급된 수량
    Users,              \* 발급을 요청하는 사용자 집합
    Members,            \* 그중 member-api 가 유효하다고 응답하는 회원 집합
    Servers,            \* 동시에 요청을 처리하는 coupon-api 워커 집합
    NoUser,             \* "처리 중인 사용자 없음"을 나타내는 모델 값
    MaxRedelivery,      \* Kafka 컨슈머가 커밋 전에 죽어 재전달되는 횟수 상한
    MaxPublishAttempts, \* coupon-api 가 Kafka 발행을 시도하는 최대 횟수
    AtomicReserve,      \* BOOLEAN, 위 설명 참고
    IdempotentConsumer, \* BOOLEAN, 위 설명 참고
    CompensateOnAmbiguousFailure, \* BOOLEAN, 위 설명 참고
    DbLimitGuard,       \* BOOLEAN, 위 설명 참고
    MaxRedisDataLoss    \* Redis 데이터 유실 장애가 일어나는 횟수 상한 (0 = 유실 없음)

ASSUME
    /\ Limit \in Nat \ {0}
    /\ PerMemberLimit \in Nat \ {0}
    /\ InitialIssued \in 0..Limit
    /\ Members \subseteq Users
    /\ Servers # {}
    /\ MaxRedelivery \in Nat
    /\ AtomicReserve \in BOOLEAN
    /\ IdempotentConsumer \in BOOLEAN
    /\ MaxPublishAttempts \in Nat \ {0}
    /\ CompensateOnAmbiguousFailure \in BOOLEAN
    /\ NoUser \notin Users
    /\ DbLimitGuard \in BOOLEAN
    /\ MaxRedisDataLoss \in Nat

Slots  == 1..PerMemberLimit
NoSlot == 0

\* 발급 이벤트이자 발급 한 건의 식별자
Messages == [user : Users, slot : Slots]

PCs == {"idle",        \* 요청 대기
        "checkMember", \* member-api 호출
        "reserve",     \* Redis 선점 시도 (원자 or 읽기 단계)
        "write",       \* (나이브 전용) 읽은 값을 근거로 INCR
        "publish"}     \* Kafka 발행

VARIABLES
    \* coupon-api 인스턴스 상태
    pc,             \* pc[s]     : 서버 s 의 처리 단계
    req,            \* req[s]    : 서버 s 가 처리 중인 사용자
    seenCount,      \* seenCount[s] : (나이브) GET 으로 읽은 카운터 값
    reqSlot,        \* reqSlot[s] : 선점한 자리 (나이브에서는 읽어 둔 빈 자리)
    publishAttempts,\* publishAttempts[s] : 결과가 불확실하게 끝난 발행 시도 횟수
    \* Redis
    redisCount,     \* 발급(선점)된 쿠폰 수 카운터
    redisSlots,     \* 선점된 (회원, 자리) Set
    redisDataLosses,\* 지금까지 일어난 Redis 데이터 유실 횟수
    \* Kafka
    topic,          \* 발행된 발급 이벤트 (회원, 자리) 의 로그
    offset,         \* 컨슈머가 커밋한 오프셋
    inFlight,       \* 컨슈머가 처리했지만 아직 커밋하지 않은 메시지가 있는가
    redeliveries,   \* 지금까지 발생한 재전달 횟수
    \* DB
    dbCount,        \* 발급 테이블의 행 수 (= 실제 발급된 쿠폰 수)
    dbSlots         \* 발급 테이블에 존재하는 (회원, 자리) 집합

serverVars == <<pc, req, seenCount, reqSlot, publishAttempts>>
redisVars  == <<redisCount, redisSlots, redisDataLosses>>
kafkaVars  == <<topic, offset, inFlight, redeliveries>>
dbVars     == <<dbCount, dbSlots>>
vars       == <<serverVars, redisVars, kafkaVars, dbVars>>

-----------------------------------------------------------------------------
TypeOK ==
    /\ pc        \in [Servers -> PCs]
    /\ req       \in [Servers -> Users \cup {NoUser}]
    /\ seenCount \in [Servers -> Nat]
    /\ reqSlot   \in [Servers -> Slots \cup {NoSlot}]
    /\ publishAttempts \in [Servers -> 0..MaxPublishAttempts]
    /\ redisCount \in Nat
    /\ redisSlots \subseteq Messages
    /\ redisDataLosses \in 0..MaxRedisDataLoss
    /\ topic \in Seq(Messages)
    /\ offset \in 0..Len(topic)
    /\ inFlight \in BOOLEAN
    /\ redeliveries \in 0..MaxRedelivery
    /\ dbCount \in Nat
    /\ dbSlots \subseteq Messages

Init ==
    /\ pc        = [s \in Servers |-> "idle"]
    /\ req       = [s \in Servers |-> NoUser]
    /\ seenCount = [s \in Servers |-> 0]
    /\ reqSlot   = [s \in Servers |-> NoSlot]
    /\ publishAttempts = [s \in Servers |-> 0]
    /\ redisCount = InitialIssued
    /\ redisSlots = {}
    /\ redisDataLosses = 0
    /\ topic = << >>
    /\ offset = 0
    /\ inFlight = FALSE
    /\ redeliveries = 0
    /\ dbCount = InitialIssued
    /\ dbSlots = {}

Finish(s) ==
    /\ pc'        = [pc EXCEPT ![s] = "idle"]
    /\ req'       = [req EXCEPT ![s] = NoUser]
    /\ seenCount' = [seenCount EXCEPT ![s] = 0]
    /\ reqSlot'   = [reqSlot EXCEPT ![s] = NoSlot]
    /\ publishAttempts' = [publishAttempts EXCEPT ![s] = 0]

SlotsOf(set, u) == {m.slot : m \in {x \in set : x.user = u}}
FreeSlots(u)    == Slots \ SlotsOf(redisSlots, u)
MinOf(S)        == CHOOSE x \in S : \A y \in S : x <= y

\* 서버 s 가 지금 처리 중인 발급 이벤트
Message(s) == [user |-> req[s], slot |-> reqSlot[s]]

\* Redis 선점 보상 (publish_fail_compensate.lua): SREM 이 실제로 지웠을 때만 DECR 한다.
\* 그 사이 Redis 가 이 자리를 잃었으면 아무것도 하지 않는다. 이 조건이 없으면 카운터가 두 번 줄어
\* RedisConsistent 가 깨진다 (TLC 가 Redis 유실 모델에서 찾은 경우).
Compensate(m) ==
    IF m \in redisSlots
      THEN /\ redisSlots' = redisSlots \ {m}
           /\ redisCount' = redisCount - 1
      ELSE UNCHANGED <<redisSlots, redisCount>>

-----------------------------------------------------------------------------
(* coupon-api *)

\* 사용자 u 의 발급 요청이 서버 s 에 도착. 같은 사용자가 여러 번(동시에도) 요청할 수 있다.
Request(s, u) ==
    /\ pc[s] = "idle"
    /\ pc'  = [pc EXCEPT ![s] = "checkMember"]
    /\ req' = [req EXCEPT ![s] = u]
    /\ UNCHANGED <<seenCount, reqSlot, publishAttempts, redisVars, kafkaVars, dbVars>>

\* member-api 로 회원 검증. 회원이 아니면 거절.
CheckMember(s) ==
    /\ pc[s] = "checkMember"
    /\ IF req[s] \in Members
         THEN /\ pc' = [pc EXCEPT ![s] = "reserve"]
              /\ UNCHANGED <<req, seenCount, reqSlot, publishAttempts>>
         ELSE Finish(s)
    /\ UNCHANGED <<redisVars, kafkaVars, dbVars>>

\* [안전한 설계] Redis Lua 스크립트: 하나의 원자 스텝
\*   if 회원 u 의 빈 자리가 없음    -> MEMBER_LIMIT
\*   elseif GET(count) >= Limit  -> SOLD_OUT
\*   else 가장 작은 빈 자리를 SADD; INCR(count) -> OK
ReserveAtomic(s) ==
    /\ AtomicReserve
    /\ pc[s] = "reserve"
    /\ LET u == req[s] IN
       IF FreeSlots(u) = {} \/ redisCount >= Limit
         THEN /\ Finish(s)
              /\ UNCHANGED redisVars
         ELSE LET slot == MinOf(FreeSlots(u)) IN
              /\ redisSlots' = redisSlots \cup {[user |-> u, slot |-> slot]}
              /\ redisCount' = redisCount + 1
              /\ reqSlot' = [reqSlot EXCEPT ![s] = slot]
              /\ pc' = [pc EXCEPT ![s] = "publish"]
              /\ UNCHANGED <<req, seenCount, publishAttempts, redisDataLosses>>
    /\ UNCHANGED <<kafkaVars, dbVars>>

\* [잘못된 설계] 1단계: 카운터와 회원의 빈 자리를 각각 읽어 둔다.
ReadStock(s) ==
    /\ ~AtomicReserve
    /\ pc[s] = "reserve"
    /\ seenCount' = [seenCount EXCEPT ![s] = redisCount]
    /\ reqSlot'   = [reqSlot EXCEPT ![s] =
                       IF FreeSlots(req[s]) = {} THEN NoSlot ELSE MinOf(FreeSlots(req[s]))]
    /\ pc'        = [pc EXCEPT ![s] = "write"]
    /\ UNCHANGED <<req, publishAttempts, redisVars, kafkaVars, dbVars>>

\* [잘못된 설계] 2단계: 읽어 둔 (이미 낡았을 수 있는) 값을 근거로 판단하고 INCR / SADD.
WriteStock(s) ==
    /\ pc[s] = "write"
    /\ IF reqSlot[s] = NoSlot \/ seenCount[s] >= Limit
         THEN /\ Finish(s)
              /\ UNCHANGED redisVars
         ELSE /\ redisSlots' = redisSlots \cup {Message(s)}
              /\ redisCount' = redisCount + 1
              /\ pc' = [pc EXCEPT ![s] = "publish"]
              /\ UNCHANGED <<req, seenCount, reqSlot, publishAttempts, redisDataLosses>>
    /\ UNCHANGED <<kafkaVars, dbVars>>

\* Kafka 발행 성공: 브로커 ack 를 받음 (acks=all, 멱등 프로듀서).
Publish(s) ==
    /\ pc[s] = "publish"
    /\ publishAttempts[s] < MaxPublishAttempts
    /\ topic' = Append(topic, Message(s))
    /\ Finish(s)
    /\ UNCHANGED <<offset, inFlight, redeliveries, redisVars, dbVars>>

\* Kafka 발행이 "확실히" 실패 (직렬화 오류, 브로커의 명시적 거절 등으로
\* 브로커에 기록되지 않았음이 보장됨) -> Redis 선점 보상(롤백).
\* 단, 앞서 결과가 불확실한 시도가 한 번도 없었을 때만 보상한다. 앞선 시도의 메시지가
\* 이미 토픽에 기록되었을 수 있기 때문이다 (TLC 가 TopicOnlyReserved 위반으로 찾아낸 경우).
PublishFailCompensate(s) ==
    /\ pc[s] = "publish"
    /\ publishAttempts[s] = 0
    /\ Compensate(Message(s))
    /\ Finish(s)
    /\ UNCHANGED <<redisDataLosses, kafkaVars, dbVars>>

\* 결과가 불확실한 발행 실패 (타임아웃, 네트워크 단절 등). 브로커에 기록되었을 수도
\* (written = TRUE), 아닐 수도 있으며 서버는 둘을 구분할 수 없다.
\* [안전한 설계] 보상하지 않고 같은 메시지를 다시 발행한다. 토픽에 같은 회원의 메시지가
\* 중복으로 쌓일 수 있으며, 이는 멱등 컨슈머가 흡수한다.
PublishAmbiguousFailure(s) ==
    /\ ~CompensateOnAmbiguousFailure
    /\ pc[s] = "publish"
    /\ publishAttempts[s] < MaxPublishAttempts
    /\ \E written \in BOOLEAN :
          topic' = IF written THEN Append(topic, Message(s)) ELSE topic
    /\ publishAttempts' = [publishAttempts EXCEPT ![s] = @ + 1]
    /\ UNCHANGED <<pc, req, seenCount, reqSlot, offset, inFlight, redeliveries,
                   redisVars, dbVars>>

\* [잘못된 설계] 불확실한 실패를 확실한 실패처럼 보상한다.
PublishAmbiguousFailureCompensate(s) ==
    /\ CompensateOnAmbiguousFailure
    /\ pc[s] = "publish"
    /\ publishAttempts[s] < MaxPublishAttempts
    /\ \E written \in BOOLEAN :
          topic' = IF written THEN Append(topic, Message(s)) ELSE topic
    /\ Compensate(Message(s))
    /\ Finish(s)
    /\ UNCHANGED <<redisDataLosses, offset, inFlight, redeliveries, dbVars>>

\* 선점을 유지한 채 발행을 포기 (PUBLISH_PENDING). 다음 두 경우다.
\*   - 불확실한 실패가 MaxPublishAttempts 번 반복됨
\*   - 불확실한 실패 뒤의 재시도가 확실히 실패함 (앞선 시도가 기록됐을 수 있어 보상 불가)
\* 쿠폰이 덜 발급될 수는 있어도 더 발급되지는 않는다.
PublishGiveUp(s) ==
    /\ pc[s] = "publish"
    /\ publishAttempts[s] > 0
    /\ Finish(s)
    /\ UNCHANGED <<redisVars, kafkaVars, dbVars>>

\* coupon-api 인스턴스가 처리 도중 죽음. 진행 중이던 선점은 보상되지 않는다
\* (쿠폰이 덜 발급될 수는 있어도 더 발급되지는 않는다).
ServerCrash(s) ==
    /\ pc[s] # "idle"
    /\ Finish(s)
    /\ UNCHANGED <<redisVars, kafkaVars, dbVars>>

-----------------------------------------------------------------------------
(* Redis 장애 *)

\* Redis 가 선점 데이터 일부를 잃는다: AOF 없이 재시작, 비동기 복제 중 장애 조치로 최근 쓰기 유실,
\* 운영 실수로 키 삭제 등. 잃어버린 자리는 Redis 기준으로 "아직 비어 있는 자리"가 되고
\* 그 수만큼 카운터도 줄어든다. 즉 이미 발급한 수량이 다시 비어 다른 요청이 가져갈 수 있다.
RedisDataLoss ==
    /\ redisDataLosses < MaxRedisDataLoss
    /\ \E lost \in SUBSET redisSlots :
          /\ lost # {}
          /\ redisSlots' = redisSlots \ lost
          /\ redisCount' = redisCount - Cardinality(lost)
    /\ redisDataLosses' = redisDataLosses + 1
    /\ UNCHANGED <<serverVars, kafkaVars, dbVars>>

-----------------------------------------------------------------------------
(* coupon-consumer (Kafka -> DB) *)

\* 다음 메시지를 가져와 DB 에 INSERT. 오프셋 커밋은 아직 하지 않는다.
\* INSERT 와 DB 한도 확인은 한 트랜잭션이므로 하나의 원자 스텝이다.
ConsumeAndInsert ==
    /\ ~inFlight
    /\ offset < Len(topic)
    /\ LET m == topic[offset + 1] IN
       IF IdempotentConsumer /\ m \in dbSlots
         THEN UNCHANGED dbVars                    \* 유니크 제약 위반 -> 무시
       ELSE IF DbLimitGuard /\ dbCount >= Limit
         THEN UNCHANGED dbVars                    \* DB 한도 초과 -> 트랜잭션 롤백, 발급 거절
         ELSE /\ dbSlots' = dbSlots \cup {m}
              /\ dbCount' = dbCount + 1
    /\ inFlight' = TRUE
    /\ UNCHANGED <<topic, offset, redeliveries, serverVars, redisVars>>

\* 오프셋 커밋.
CommitOffset ==
    /\ inFlight
    /\ offset'   = offset + 1
    /\ inFlight' = FALSE
    /\ UNCHANGED <<topic, redeliveries, serverVars, redisVars, dbVars>>

\* INSERT 후 커밋 전에 컨슈머가 죽음 -> 같은 메시지가 재전달된다 (at-least-once).
ConsumerCrash ==
    /\ inFlight
    /\ redeliveries < MaxRedelivery
    /\ inFlight'     = FALSE
    /\ redeliveries' = redeliveries + 1
    /\ UNCHANGED <<topic, offset, serverVars, redisVars, dbVars>>

-----------------------------------------------------------------------------
Next ==
    \/ \E s \in Servers, u \in Users : Request(s, u)
    \/ \E s \in Servers :
          \/ CheckMember(s)
          \/ ReserveAtomic(s)
          \/ ReadStock(s)
          \/ WriteStock(s)
          \/ Publish(s)
          \/ PublishFailCompensate(s)
          \/ PublishAmbiguousFailure(s)
          \/ PublishAmbiguousFailureCompensate(s)
          \/ PublishGiveUp(s)
          \/ ServerCrash(s)
    \/ RedisDataLoss
    \/ ConsumeAndInsert
    \/ CommitOffset
    \/ ConsumerCrash

Spec == Init /\ [][Next]_vars

\* 대칭 축소용 (cfg 의 SYMMETRY). 서버끼리, 회원끼리, 비회원끼리는 이름을 서로 바꿔도
\* 명세의 동작이 같다. 그래서 TLC 는 이름만 다른 상태를 하나로 보고 한 번만 검사한다.
\* 명세가 이 집합들을 대칭으로 다루는 동안에만 쓸 수 있다. 특정 서버나 회원을 따로 다루는 조건
\* (예: "s1 은 먼저 처리") 을 추가하면 SYMMETRY 를 cfg 에서 빼야 한다.
Symmetry == Permutations(Servers) \cup Permutations(Members) \cup Permutations(Users \ Members)

-----------------------------------------------------------------------------
(* 안전성 (Safety) *)

\* ★ 핵심 성질: 실제 발급(DB)된 쿠폰은 한도를 넘지 않는다. (10,001 장 발급 금지)
NoOverIssuance == dbCount <= Limit

\* Redis 선점 카운터도 한도를 넘지 않는다.
RedisNoOverReserve == redisCount <= Limit

\* 한 자리로 두 장이 발급되지 않는다 (DB 행 수 = 이전 발급분 + 서로 다른 자리 수).
NoDuplicateIssuance == dbCount = InitialIssued + Cardinality(dbSlots)

\* 어떤 회원도 PerMemberLimit 장보다 많이 받지 않는다 (R02). 행마다 자리가 다르다는
\* NoDuplicateIssuance 와 함께 성립해야 실제 장수의 한도가 된다.
MemberLimit == \A u \in Users : Cardinality(SlotsOf(dbSlots, u)) <= PerMemberLimit

\* DB 에 발급된 자리는 반드시 Redis 에서 선점된 자리다.
\* Redis 가 데이터를 잃으면 성립하지 않는다(잃어버린 자리는 DB 에만 남는다). 그래서 유실이 없었던
\* 동안에만 요구한다. 유실이 있어도 NoOverIssuance 는 DbLimitGuard 가 지킨다.
IssuedOnlyIfReserved == redisDataLosses = 0 => dbSlots \subseteq redisSlots

\* Redis 카운터와 선점된 자리 Set 이 일치한다.
RedisConsistent == redisCount = InitialIssued + Cardinality(redisSlots)

\* 회원이 아닌 사용자에게는 발급되지 않는다.
OnlyMembersIssued == \A m \in dbSlots : m.user \in Members

Safety ==
    /\ NoOverIssuance
    /\ RedisNoOverReserve
    /\ NoDuplicateIssuance
    /\ MemberLimit
    /\ IssuedOnlyIfReserved
    /\ RedisConsistent
    /\ OnlyMembersIssued

\* 위 성질을 귀납적으로 지탱하는 보조 불변식:
\* 토픽에 들어간 메시지는 모두 선점된 자리의 것이다. (Redis 유실이 없었던 동안)
TopicOnlyReserved ==
    redisDataLosses = 0 => \A i \in 1..Len(topic) : topic[i] \in redisSlots

\* 발급 수는 단조 증가한다 (발급된 쿠폰이 회수되지 않는다).
IssuedMonotonic == [][dbCount' >= dbCount]_dbCount

=============================================================================
