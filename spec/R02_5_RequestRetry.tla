------------------------- MODULE R02_5_RequestRetry -------------------------
(***************************************************************************)
(* R02.5 : 재시도 중복 발급 방지 - 같은 요청을 몇 번 다시 보내도 한 장만 발급      *)
(*                                                                         *)
(*   응답을 받지 못한 클라이언트는 같은 요청 ID 로 다시 요청한다. 앞선 요청이       *)
(*   아직 처리 중이거나, 이미 발행됐거나, 도중에 죽었을 수 있다.                  *)
(*                                                                         *)
(* 설계                                                                     *)
(*   - Redis 는 자리마다 어떤 요청이 선점했는지 함께 저장한다. 같은 요청 ID 가      *)
(*     다시 오면 새 자리를 주지 않고 원래 자리를 돌려준다(재사용).                 *)
(*   - 재사용한 서버는 같은 메시지를 다시 발행한다. 앞선 요청이 발행 전에 죽었어도     *)
(*     이때 발급되고, 이미 발행됐다면 DB 가 중복을 무시한다.                      *)
(*   - 한 번이라도 재사용된 자리는 보상하지 않는다. 다른 서버가 이미 발행했을 수 있다.  *)
(*   - DB 는 (coupon_id, member_id, request_id) 유니크 제약도 둔다. Redis 가    *)
(*     데이터를 잃어 같은 요청이 다른 자리를 받아도 한 장만 남는다.                 *)
(*                                                                         *)
(* R01, R02 와의 관계                                                        *)
(*   재사용은 R01, R02 에 없는 동작이므로 두 한도를 이 명세에서 다시 검사한다.      *)
(*   회원 확인, 한도 확인의 원자성, DB 한도와 자리 유니크 제약은 R01, R02 의        *)
(*   안전한 설계로 고정한다. Redis 카운터는 Cardinality(redisSlots) 로 본다.     *)
(*                                                                         *)
(* 설계 선택 상수                                                            *)
(*   ReplayByRequestId  TRUE : 같은 요청 ID 면 원래 자리를 재사용               *)
(*                      FALSE: 요청 ID 를 무시하고 매번 새 자리를 선점            *)
(*   CompensateReplayed FALSE: 재사용된 자리는 보상하지 않음                    *)
(*                      TRUE : 재사용 여부를 보지 않고 보상 (잘못된 설계)          *)
(*   DbRequestGuard     TRUE : DB (coupon_id, member_id, request_id) 유니크 제약 *)
(*                      FALSE: DB 는 요청 ID 를 확인하지 않음                    *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, Sequences, TLC

CONSTANTS
    Limit,              \* 캠페인의 총 발급 한도
    PerMemberLimit,     \* 캠페인의 회원별 한도
    Users,              \* 발급을 요청하는 회원 집합
    RequestIds,         \* 클라이언트가 붙이는 요청 ID 집합. 회원마다 따로 센다
    Servers,            \* 동시에 요청을 처리하는 coupon-api 워커 집합
    NoUser,             \* "처리 중인 사용자 없음"을 나타내는 모델 값
    NoRequest,          \* "처리 중인 요청 없음"을 나타내는 모델 값
    MaxRequests,        \* 재시도를 포함해 도착하는 요청 수 상한 (모델 크기 제한)
    MaxRedelivery,      \* Kafka 재전달 횟수 상한
    MaxPublishAttempts, \* Kafka 발행을 시도하는 최대 횟수
    MaxRedisDataLoss,   \* Redis 데이터 유실 장애가 일어나는 횟수 상한 (0 = 유실 없음)
    ReplayByRequestId,  \* BOOLEAN, 위 설명 참고
    CompensateReplayed, \* BOOLEAN, 위 설명 참고
    DbRequestGuard      \* BOOLEAN, 위 설명 참고

ASSUME
    /\ Limit \in Nat \ {0}
    /\ PerMemberLimit \in Nat \ {0}
    /\ Servers # {}
    /\ NoUser \notin Users
    /\ NoRequest \notin RequestIds
    /\ MaxRequests \in Nat
    /\ MaxRedelivery \in Nat
    /\ MaxPublishAttempts \in Nat \ {0}
    /\ MaxRedisDataLoss \in Nat
    /\ ReplayByRequestId \in BOOLEAN
    /\ CompensateReplayed \in BOOLEAN
    /\ DbRequestGuard \in BOOLEAN

Slots  == 1..PerMemberLimit
NoSlot == 0

PCs == {"idle",     \* 요청 대기
        "reserve",  \* Redis 선점 시도
        "publish"}  \* Kafka 발행

\* 발급 이벤트이자 발급 한 건
Messages == [user : Users, slot : Slots, id : RequestIds]

\* Redis 에 저장하는 선점 한 건. replayed 는 같은 요청 ID 로 재사용된 적이 있는지
Reservations == [user : Users, slot : Slots, id : RequestIds, replayed : BOOLEAN]

VARIABLES
    \* coupon-api 인스턴스 상태
    pc,             \* pc[s]      : 서버 s 의 처리 단계
    req,            \* req[s]     : 서버 s 가 처리 중인 회원
    reqId,          \* reqId[s]   : 서버 s 가 처리 중인 요청 ID
    reqSlot,        \* reqSlot[s] : 선점했거나 재사용한 자리
    replaying,      \* replaying[s] : 앞선 요청의 자리를 재사용했는가
    publishAttempts,\* publishAttempts[s] : 결과가 불확실하게 끝난 발행 시도 횟수
    requests,       \* 지금까지 도착한 요청 수
    \* Redis
    redisSlots,     \* 선점된 자리 집합 (Reservations)
    redisDataLosses,\* 지금까지 일어난 Redis 데이터 유실 횟수
    \* Kafka
    topic,          \* 발행된 발급 이벤트의 로그
    offset,         \* 컨슈머가 커밋한 오프셋
    inFlight,       \* 처리했지만 아직 커밋하지 않은 메시지가 있는가
    redeliveries,   \* 지금까지 발생한 재전달 횟수
    \* DB
    dbSlots         \* 발급 테이블의 행 집합 (Messages)

serverVars == <<pc, req, reqId, reqSlot, replaying, publishAttempts>>
redisVars  == <<redisSlots, redisDataLosses>>
kafkaVars  == <<topic, offset, inFlight, redeliveries>>
vars       == <<serverVars, requests, redisVars, kafkaVars, dbSlots>>

-----------------------------------------------------------------------------
TypeOK ==
    /\ pc        \in [Servers -> PCs]
    /\ req       \in [Servers -> Users \cup {NoUser}]
    /\ reqId     \in [Servers -> RequestIds \cup {NoRequest}]
    /\ reqSlot   \in [Servers -> Slots \cup {NoSlot}]
    /\ replaying \in [Servers -> BOOLEAN]
    /\ publishAttempts \in [Servers -> 0..MaxPublishAttempts]
    /\ requests \in 0..MaxRequests
    /\ redisSlots \subseteq Reservations
    /\ redisDataLosses \in 0..MaxRedisDataLoss
    /\ topic \in Seq(Messages)
    /\ offset \in 0..Len(topic)
    /\ inFlight \in BOOLEAN
    /\ redeliveries \in 0..MaxRedelivery
    /\ dbSlots \subseteq Messages

Init ==
    /\ pc        = [s \in Servers |-> "idle"]
    /\ req       = [s \in Servers |-> NoUser]
    /\ reqId     = [s \in Servers |-> NoRequest]
    /\ reqSlot   = [s \in Servers |-> NoSlot]
    /\ replaying = [s \in Servers |-> FALSE]
    /\ publishAttempts = [s \in Servers |-> 0]
    /\ requests = 0
    /\ redisSlots = {}
    /\ redisDataLosses = 0
    /\ topic = << >>
    /\ offset = 0
    /\ inFlight = FALSE
    /\ redeliveries = 0
    /\ dbSlots = {}

Finish(s) ==
    /\ pc'        = [pc EXCEPT ![s] = "idle"]
    /\ req'       = [req EXCEPT ![s] = NoUser]
    /\ reqId'     = [reqId EXCEPT ![s] = NoRequest]
    /\ reqSlot'   = [reqSlot EXCEPT ![s] = NoSlot]
    /\ replaying' = [replaying EXCEPT ![s] = FALSE]
    /\ publishAttempts' = [publishAttempts EXCEPT ![s] = 0]

FreeSlots(u) == Slots \ {r.slot : r \in {x \in redisSlots : x.user = u}}
MinOf(S)     == CHOOSE x \in S : \A y \in S : x <= y

\* 서버 s 가 지금 처리 중인 발급 이벤트
Message(s) == [user |-> req[s], slot |-> reqSlot[s], id |-> reqId[s]]

\* 선점 r 이 메시지 m 의 자리이고 같은 요청의 것인가
Holds(r, m) == r.user = m.user /\ r.slot = m.slot /\ r.id = m.id

-----------------------------------------------------------------------------
(* coupon-api *)

\* 회원 u 의 요청 id 가 서버 s 에 도착. 같은 (u, id) 가 여러 번, 동시에도 올 수 있다 (재시도).
Request(s, u, id) ==
    /\ pc[s] = "idle"
    /\ requests < MaxRequests
    /\ requests' = requests + 1
    /\ pc'    = [pc EXCEPT ![s] = "reserve"]
    /\ req'   = [req EXCEPT ![s] = u]
    /\ reqId' = [reqId EXCEPT ![s] = id]
    /\ UNCHANGED <<reqSlot, replaying, publishAttempts, redisVars, kafkaVars, dbSlots>>

\* Redis Lua 스크립트: 하나의 원자 스텝
\*   if 이 요청이 선점한 자리가 있음      -> 그 자리를 재사용하고 replayed 로 표시
\*   elseif 회원의 빈 자리가 없음       -> MEMBER_LIMIT
\*   elseif 선점된 수 >= Limit        -> SOLD_OUT
\*   else 가장 작은 빈 자리를 선점       -> OK
ReserveAtomic(s) ==
    /\ pc[s] = "reserve"
    /\ LET u    == req[s]
           mine == {r \in redisSlots : r.user = u /\ r.id = reqId[s]}
       IN
       IF ReplayByRequestId /\ mine # {}
         THEN LET r == CHOOSE x \in mine : TRUE IN
              /\ redisSlots' = (redisSlots \ {r}) \cup {[r EXCEPT !.replayed = TRUE]}
              /\ reqSlot' = [reqSlot EXCEPT ![s] = r.slot]
              /\ replaying' = [replaying EXCEPT ![s] = TRUE]
              /\ pc' = [pc EXCEPT ![s] = "publish"]
              /\ UNCHANGED <<req, reqId, publishAttempts>>
       ELSE IF FreeSlots(u) = {} \/ Cardinality(redisSlots) >= Limit
         THEN /\ Finish(s)
              /\ UNCHANGED redisSlots
         ELSE LET slot == MinOf(FreeSlots(u)) IN
              /\ redisSlots' = redisSlots \cup
                     {[user |-> u, slot |-> slot, id |-> reqId[s], replayed |-> FALSE]}
              /\ reqSlot' = [reqSlot EXCEPT ![s] = slot]
              /\ pc' = [pc EXCEPT ![s] = "publish"]
              /\ UNCHANGED <<req, reqId, replaying, publishAttempts>>
    /\ UNCHANGED <<requests, redisDataLosses, kafkaVars, dbSlots>>

\* Kafka 발행 성공: 브로커 ack 를 받음.
Publish(s) ==
    /\ pc[s] = "publish"
    /\ publishAttempts[s] < MaxPublishAttempts
    /\ topic' = Append(topic, Message(s))
    /\ Finish(s)
    /\ UNCHANGED <<requests, offset, inFlight, redeliveries, redisVars, dbSlots>>

\* Kafka 발행이 확실히 실패. 이 서버가 처음 선점했고 앞서 불확실한 시도가 없었을 때만 보상을 시도한다.
\* Redis 는 그 사이 다른 서버가 재사용한 자리(replayed)면 지우지 않는다. 이때는 선점을 유지한 채 끝나고
\* (PUBLISH_PENDING), 클라이언트는 같은 요청 ID 로 다시 요청할 수 있다.
PublishFailCompensate(s) ==
    /\ pc[s] = "publish"
    /\ publishAttempts[s] = 0
    /\ CompensateReplayed \/ ~replaying[s]
    /\ redisSlots' = {r \in redisSlots :
                          ~(Holds(r, Message(s)) /\ (CompensateReplayed \/ ~r.replayed))}
    /\ Finish(s)
    /\ UNCHANGED <<requests, redisDataLosses, kafkaVars, dbSlots>>

\* 결과가 불확실한 발행 실패. 보상하지 않고 같은 메시지를 다시 발행한다.
PublishAmbiguousFailure(s) ==
    /\ pc[s] = "publish"
    /\ publishAttempts[s] < MaxPublishAttempts
    /\ \E written \in BOOLEAN :
          topic' = IF written THEN Append(topic, Message(s)) ELSE topic
    /\ publishAttempts' = [publishAttempts EXCEPT ![s] = @ + 1]
    /\ UNCHANGED <<pc, req, reqId, reqSlot, replaying, requests, offset, inFlight, redeliveries,
                   redisVars, dbSlots>>

\* 선점을 유지한 채 발행을 포기 (PUBLISH_PENDING). 앞선 시도나 앞선 요청이 이미 발행했을 수 있는 경우다.
PublishGiveUp(s) ==
    /\ pc[s] = "publish"
    /\ publishAttempts[s] > 0 \/ replaying[s]
    /\ Finish(s)
    /\ UNCHANGED <<requests, redisVars, kafkaVars, dbSlots>>

\* coupon-api 인스턴스가 처리 도중 죽음. 선점은 남고, 같은 요청 ID 로 재시도하면 이어서 발행한다.
ServerCrash(s) ==
    /\ pc[s] # "idle"
    /\ Finish(s)
    /\ UNCHANGED <<requests, redisVars, kafkaVars, dbSlots>>

-----------------------------------------------------------------------------
(* Redis 장애 *)

\* Redis 가 선점 일부를 잃는다. 자리를 어떤 요청이 선점했는지도 함께 잃는다.
RedisDataLoss ==
    /\ redisDataLosses < MaxRedisDataLoss
    /\ \E lost \in SUBSET redisSlots :
          /\ lost # {}
          /\ redisSlots' = redisSlots \ lost
    /\ redisDataLosses' = redisDataLosses + 1
    /\ UNCHANGED <<serverVars, requests, kafkaVars, dbSlots>>

-----------------------------------------------------------------------------
(* coupon-consumer (Kafka -> DB) *)

\* 다음 메시지를 가져와 DB 에 INSERT. 같은 자리나 같은 요청의 행이 이미 있으면 무시하고,
\* 총 한도에 닿았으면 거절한다.
ConsumeAndInsert ==
    /\ ~inFlight
    /\ offset < Len(topic)
    /\ LET m == topic[offset + 1] IN
       IF \/ \E d \in dbSlots : d.user = m.user /\ d.slot = m.slot
          \/ DbRequestGuard /\ \E d \in dbSlots : d.user = m.user /\ d.id = m.id
          \/ Cardinality(dbSlots) >= Limit
         THEN UNCHANGED dbSlots
         ELSE dbSlots' = dbSlots \cup {m}
    /\ inFlight' = TRUE
    /\ UNCHANGED <<topic, offset, redeliveries, serverVars, requests, redisVars>>

\* 오프셋 커밋.
CommitOffset ==
    /\ inFlight
    /\ offset'   = offset + 1
    /\ inFlight' = FALSE
    /\ UNCHANGED <<topic, redeliveries, serverVars, requests, redisVars, dbSlots>>

\* INSERT 후 커밋 전에 컨슈머가 죽음 -> 같은 메시지가 재전달된다 (at-least-once).
ConsumerCrash ==
    /\ inFlight
    /\ redeliveries < MaxRedelivery
    /\ inFlight'     = FALSE
    /\ redeliveries' = redeliveries + 1
    /\ UNCHANGED <<topic, offset, serverVars, requests, redisVars, dbSlots>>

-----------------------------------------------------------------------------
Next ==
    \/ \E s \in Servers, u \in Users, id \in RequestIds : Request(s, u, id)
    \/ \E s \in Servers :
          \/ ReserveAtomic(s)
          \/ Publish(s)
          \/ PublishFailCompensate(s)
          \/ PublishAmbiguousFailure(s)
          \/ PublishGiveUp(s)
          \/ ServerCrash(s)
    \/ RedisDataLoss
    \/ ConsumeAndInsert
    \/ CommitOffset
    \/ ConsumerCrash

Spec == Init /\ [][Next]_vars

\* 대칭 축소용 (cfg 의 SYMMETRY). 자리 번호는 순서가 있으므로 (MinOf) 넣지 않는다.
Symmetry == Permutations(Servers) \cup Permutations(Users) \cup Permutations(RequestIds)

-----------------------------------------------------------------------------
(* 안전성 (Safety) *)

\* ★ 핵심 성질: 같은 요청은 몇 번을 다시 보내도 한 장만 발급된다.
OneIssuePerRequest ==
    \A a, b \in dbSlots : (a.user = b.user /\ a.id = b.id) => a = b

\* 같은 요청이 두 자리를 선점하지 않는다.
OneReservationPerRequest ==
    \A a, b \in redisSlots : (a.user = b.user /\ a.id = b.id) => a = b

\* 재시도가 섞여도 R01, R02 의 한도가 지켜진다.
NoOverIssuance     == Cardinality(dbSlots) <= Limit
RedisNoOverReserve == Cardinality(redisSlots) <= Limit
MemberLimit        == \A u \in Users : Cardinality({d \in dbSlots : d.user = u}) <= PerMemberLimit

\* 토픽의 메시지는 모두 그 요청이 선점한 자리의 것이다. 재사용된 자리를 보상하면 깨진다.
\* (Redis 유실이 없었던 동안)
TopicOnlyReserved ==
    redisDataLosses = 0 =>
        \A i \in 1..Len(topic) : \E r \in redisSlots : Holds(r, topic[i])

\* DB 에 발급된 자리는 모두 그 요청이 선점한 자리다. (Redis 유실이 없었던 동안)
IssuedOnlyIfReserved ==
    redisDataLosses = 0 => \A d \in dbSlots : \E r \in redisSlots : Holds(r, d)

\* 발급된 쿠폰이 회수되지 않는다.
IssuedMonotonic == [][dbSlots \subseteq dbSlots']_dbSlots

=============================================================================
