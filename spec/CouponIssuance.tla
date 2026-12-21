--------------------------- MODULE CouponIssuance ---------------------------
(***************************************************************************)
(* 선착순 쿠폰 발급 시스템 (MSA) 의 초과 발급 방지 명세                       *)
(*                                                                         *)
(*   보장하려는 성질: 1만 장 한도에서 10,001 번째 쿠폰은 절대 발급되지 않는다.   *)
(*                                                                         *)
(* 모델링한 구성 요소                                                        *)
(*   - member-api   : 발급 요청한 사용자가 유효한 회원인지 검증               *)
(*   - coupon-api   : 여러 인스턴스(Servers)가 동시에 요청을 처리             *)
(*   - Redis        : 발급 수량 카운터 + 발급받은 회원 Set (선점/예약)        *)
(*   - Kafka        : 예약 성공 이벤트를 토픽에 발행 (at-least-once)          *)
(*   - coupon-consumer + DB : 토픽을 소비해 실제 발급 레코드를 저장            *)
(*                                                                         *)
(* 설계 선택을 상수로 두어 "안전한 설계"와 "흔한 잘못된 설계"를 같은 명세로   *)
(* 검사한다. 잘못된 설계에서는 TLC 가 10,001 장 발급 반례를 찾아야 한다.      *)
(*   AtomicReserve      TRUE : Redis Lua 스크립트로 중복확인+한도확인+증가를  *)
(*                             한 번에 원자적으로 수행                        *)
(*                      FALSE: GET 으로 읽고 나중에 INCR (check-then-act)     *)
(*   IdempotentConsumer TRUE : DB (coupon_id, member_id) 유니크 제약으로      *)
(*                             Kafka 재전달 메시지를 무시                     *)
(*                      FALSE: 재전달될 때마다 INSERT                         *)
(*   CompensateOnAmbiguousFailure                                          *)
(*                      FALSE: 기록 여부가 불확실한 발행 실패(타임아웃)는      *)
(*                             보상하지 않고 재발행                           *)
(*                      TRUE : 불확실한 실패도 실패로 보고 Redis 선점을 보상   *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, Sequences, TLC

CONSTANTS
    Limit,              \* 쿠폰 총 발급 한도 (운영 값 10000)
    InitialIssued,      \* 모델 시작 시점에 이미(다른 회원에게) 발급된 수량
    Users,              \* 발급을 요청하는 사용자 집합
    Members,            \* 그중 member-api 가 유효하다고 응답하는 회원 집합
    Servers,            \* 동시에 요청을 처리하는 coupon-api 워커 집합
    NoUser,             \* "처리 중인 사용자 없음"을 나타내는 모델 값
    MaxRedelivery,      \* Kafka 컨슈머가 커밋 전에 죽어 재전달되는 횟수 상한
    MaxPublishAttempts, \* coupon-api 가 Kafka 발행을 시도하는 최대 횟수
    AtomicReserve,      \* BOOLEAN, 위 설명 참고
    IdempotentConsumer, \* BOOLEAN, 위 설명 참고
    CompensateOnAmbiguousFailure \* BOOLEAN, 위 설명 참고

ASSUME
    /\ Limit \in Nat \ {0}
    /\ InitialIssued \in 0..Limit
    /\ Members \subseteq Users
    /\ Servers # {}
    /\ MaxRedelivery \in Nat
    /\ AtomicReserve \in BOOLEAN
    /\ IdempotentConsumer \in BOOLEAN
    /\ MaxPublishAttempts \in Nat \ {0}
    /\ CompensateOnAmbiguousFailure \in BOOLEAN
    /\ NoUser \notin Users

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
    seenDup,        \* seenDup[s]   : (나이브) SISMEMBER 로 읽은 중복 여부
    publishAttempts,\* publishAttempts[s] : 결과가 불확실하게 끝난 발행 시도 횟수
    \* Redis
    redisCount,     \* 발급(선점)된 쿠폰 수 카운터
    redisUsers,     \* 선점에 성공한 회원 Set
    \* Kafka
    topic,          \* 발행된 발급 이벤트(회원 id)의 로그
    offset,         \* 컨슈머가 커밋한 오프셋
    inFlight,       \* 컨슈머가 처리했지만 아직 커밋하지 않은 메시지가 있는가
    redeliveries,   \* 지금까지 발생한 재전달 횟수
    \* DB
    dbCount,        \* 발급 테이블의 행 수 (= 실제 발급된 쿠폰 수)
    dbUsers         \* 발급 테이블에 존재하는 회원 집합

serverVars == <<pc, req, seenCount, seenDup, publishAttempts>>
redisVars  == <<redisCount, redisUsers>>
kafkaVars  == <<topic, offset, inFlight, redeliveries>>
dbVars     == <<dbCount, dbUsers>>
vars       == <<serverVars, redisVars, kafkaVars, dbVars>>

-----------------------------------------------------------------------------
TypeOK ==
    /\ pc        \in [Servers -> PCs]
    /\ req       \in [Servers -> Users \cup {NoUser}]
    /\ seenCount \in [Servers -> Nat]
    /\ seenDup   \in [Servers -> BOOLEAN]
    /\ publishAttempts \in [Servers -> 0..MaxPublishAttempts]
    /\ redisCount \in Nat
    /\ redisUsers \subseteq Users
    /\ topic \in Seq(Users)
    /\ offset \in 0..Len(topic)
    /\ inFlight \in BOOLEAN
    /\ redeliveries \in 0..MaxRedelivery
    /\ dbCount \in Nat
    /\ dbUsers \subseteq Users

Init ==
    /\ pc        = [s \in Servers |-> "idle"]
    /\ req       = [s \in Servers |-> NoUser]
    /\ seenCount = [s \in Servers |-> 0]
    /\ seenDup   = [s \in Servers |-> FALSE]
    /\ publishAttempts = [s \in Servers |-> 0]
    /\ redisCount = InitialIssued
    /\ redisUsers = {}
    /\ topic = << >>
    /\ offset = 0
    /\ inFlight = FALSE
    /\ redeliveries = 0
    /\ dbCount = InitialIssued
    /\ dbUsers = {}

Finish(s) ==
    /\ pc'        = [pc EXCEPT ![s] = "idle"]
    /\ req'       = [req EXCEPT ![s] = NoUser]
    /\ seenCount' = [seenCount EXCEPT ![s] = 0]
    /\ seenDup'   = [seenDup EXCEPT ![s] = FALSE]
    /\ publishAttempts' = [publishAttempts EXCEPT ![s] = 0]

-----------------------------------------------------------------------------
(* coupon-api *)

\* 사용자 u 의 발급 요청이 서버 s 에 도착. 같은 사용자가 여러 번(동시에도) 요청할 수 있다.
Request(s, u) ==
    /\ pc[s] = "idle"
    /\ pc'  = [pc EXCEPT ![s] = "checkMember"]
    /\ req' = [req EXCEPT ![s] = u]
    /\ UNCHANGED <<seenCount, seenDup, publishAttempts, redisVars, kafkaVars, dbVars>>

\* member-api 로 회원 검증. 회원이 아니면 거절.
CheckMember(s) ==
    /\ pc[s] = "checkMember"
    /\ IF req[s] \in Members
         THEN /\ pc' = [pc EXCEPT ![s] = "reserve"]
              /\ UNCHANGED <<req, seenCount, seenDup, publishAttempts>>
         ELSE Finish(s)
    /\ UNCHANGED <<redisVars, kafkaVars, dbVars>>

\* [안전한 설계] Redis Lua 스크립트: 하나의 원자 스텝
\*   if SISMEMBER(users, u)        -> DUPLICATE
\*   elseif GET(count) >= limit    -> SOLD_OUT
\*   else SADD(users, u); INCR(count) -> OK
ReserveAtomic(s) ==
    /\ AtomicReserve
    /\ pc[s] = "reserve"
    /\ LET u == req[s] IN
       IF u \in redisUsers \/ redisCount >= Limit
         THEN /\ Finish(s)
              /\ UNCHANGED redisVars
         ELSE /\ redisUsers' = redisUsers \cup {u}
              /\ redisCount' = redisCount + 1
              /\ pc' = [pc EXCEPT ![s] = "publish"]
              /\ UNCHANGED <<req, seenCount, seenDup, publishAttempts>>
    /\ UNCHANGED <<kafkaVars, dbVars>>

\* [잘못된 설계] 1단계: GET count, SISMEMBER users u 를 각각 읽어 둔다.
ReadStock(s) ==
    /\ ~AtomicReserve
    /\ pc[s] = "reserve"
    /\ seenCount' = [seenCount EXCEPT ![s] = redisCount]
    /\ seenDup'   = [seenDup EXCEPT ![s] = req[s] \in redisUsers]
    /\ pc'        = [pc EXCEPT ![s] = "write"]
    /\ UNCHANGED <<req, publishAttempts, redisVars, kafkaVars, dbVars>>

\* [잘못된 설계] 2단계: 읽어 둔 (이미 낡았을 수 있는) 값을 근거로 판단하고 INCR / SADD.
WriteStock(s) ==
    /\ pc[s] = "write"
    /\ IF seenDup[s] \/ seenCount[s] >= Limit
         THEN /\ Finish(s)
              /\ UNCHANGED redisVars
         ELSE /\ redisUsers' = redisUsers \cup {req[s]}
              /\ redisCount' = redisCount + 1
              /\ pc' = [pc EXCEPT ![s] = "publish"]
              /\ UNCHANGED <<req, seenCount, seenDup, publishAttempts>>
    /\ UNCHANGED <<kafkaVars, dbVars>>

\* Kafka 발행 성공: 브로커 ack 를 받음 (acks=all, 멱등 프로듀서).
Publish(s) ==
    /\ pc[s] = "publish"
    /\ publishAttempts[s] < MaxPublishAttempts
    /\ topic' = Append(topic, req[s])
    /\ Finish(s)
    /\ UNCHANGED <<offset, inFlight, redeliveries, redisVars, dbVars>>

\* Kafka 발행이 "확실히" 실패 (직렬화 오류, 브로커의 명시적 거절 등으로
\* 브로커에 기록되지 않았음이 보장됨) -> Redis 선점 보상(롤백).
\* 단, 앞서 결과가 불확실한 시도가 한 번도 없었을 때만 보상한다. 앞선 시도의 메시지가
\* 이미 토픽에 기록되었을 수 있기 때문이다 (TLC 가 TopicOnlyReserved 위반으로 찾아낸 경우).
PublishFailCompensate(s) ==
    /\ pc[s] = "publish"
    /\ publishAttempts[s] = 0
    /\ redisUsers' = redisUsers \ {req[s]}
    /\ redisCount' = redisCount - 1
    /\ Finish(s)
    /\ UNCHANGED <<kafkaVars, dbVars>>

\* 결과가 불확실한 발행 실패 (타임아웃, 네트워크 단절 등). 브로커에 기록되었을 수도
\* (written = TRUE), 아닐 수도 있으며 서버는 둘을 구분할 수 없다.
\* [안전한 설계] 보상하지 않고 같은 메시지를 다시 발행한다. 토픽에 같은 회원의 메시지가
\* 중복으로 쌓일 수 있으며, 이는 멱등 컨슈머가 흡수한다.
PublishAmbiguousFailure(s) ==
    /\ ~CompensateOnAmbiguousFailure
    /\ pc[s] = "publish"
    /\ publishAttempts[s] < MaxPublishAttempts
    /\ \E written \in BOOLEAN :
          topic' = IF written THEN Append(topic, req[s]) ELSE topic
    /\ publishAttempts' = [publishAttempts EXCEPT ![s] = @ + 1]
    /\ UNCHANGED <<pc, req, seenCount, seenDup, offset, inFlight, redeliveries,
                   redisVars, dbVars>>

\* [잘못된 설계] 불확실한 실패를 확실한 실패처럼 보상한다.
PublishAmbiguousFailureCompensate(s) ==
    /\ CompensateOnAmbiguousFailure
    /\ pc[s] = "publish"
    /\ publishAttempts[s] < MaxPublishAttempts
    /\ \E written \in BOOLEAN :
          topic' = IF written THEN Append(topic, req[s]) ELSE topic
    /\ redisUsers' = redisUsers \ {req[s]}
    /\ redisCount' = redisCount - 1
    /\ Finish(s)
    /\ UNCHANGED <<offset, inFlight, redeliveries, dbVars>>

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
(* coupon-consumer (Kafka -> DB) *)

\* 다음 메시지를 가져와 DB 에 INSERT. 오프셋 커밋은 아직 하지 않는다.
ConsumeAndInsert ==
    /\ ~inFlight
    /\ offset < Len(topic)
    /\ LET u == topic[offset + 1] IN
       IF IdempotentConsumer /\ u \in dbUsers
         THEN UNCHANGED dbVars                    \* 유니크 제약 위반 -> 무시
         ELSE /\ dbUsers' = dbUsers \cup {u}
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
    \/ ConsumeAndInsert
    \/ CommitOffset
    \/ ConsumerCrash

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* 안전성 (Safety) *)

\* ★ 핵심 성질: 실제 발급(DB)된 쿠폰은 한도를 넘지 않는다. (10,001 장 발급 금지)
NoOverIssuance == dbCount <= Limit

\* Redis 선점 카운터도 한도를 넘지 않는다.
RedisNoOverReserve == redisCount <= Limit

\* 같은 회원에게 두 번 발급되지 않는다 (DB 행 수 = 이전 발급분 + 서로 다른 회원 수).
NoDuplicateIssuance == dbCount = InitialIssued + Cardinality(dbUsers)

\* DB 에 발급된 회원은 반드시 Redis 에서 선점에 성공한 회원이다.
IssuedOnlyIfReserved == dbUsers \subseteq redisUsers

\* Redis 카운터와 회원 Set 이 일치한다.
RedisConsistent == redisCount = InitialIssued + Cardinality(redisUsers)

\* 회원이 아닌 사용자에게는 발급되지 않는다.
OnlyMembersIssued == dbUsers \subseteq Members

Safety ==
    /\ NoOverIssuance
    /\ RedisNoOverReserve
    /\ NoDuplicateIssuance
    /\ IssuedOnlyIfReserved
    /\ RedisConsistent
    /\ OnlyMembersIssued

\* 위 성질을 귀납적으로 지탱하는 보조 불변식:
\* 토픽에 들어간 메시지는 모두 선점에 성공한 회원의 것이다.
TopicOnlyReserved == \A i \in 1..Len(topic) : topic[i] \in redisUsers

\* 발급 수는 단조 증가한다 (발급된 쿠폰이 회수되지 않는다).
IssuedMonotonic == [][dbCount' >= dbCount]_dbCount

=============================================================================
