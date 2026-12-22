--------------------- MODULE R04_5_ReservationRecovery ---------------------
(***************************************************************************)
(* R04.5 : 선점 복구 - Redis 에만 남은 선점은 언젠가 반드시 쿠폰이 된다           *)
(*                                                                         *)
(*   R04 는 DB 안의 원자성만 다룬다. Redis 와 DB 는 한 트랜잭션으로 묶을 수 없어   *)
(*   다음 경우에 선점만 남고, 클라이언트가 재시도하지 않으면 그만큼 덜 발급된다.      *)
(*     - 발행 결과를 끝내 알 수 없어 포기함 (PUBLISH_PENDING)                   *)
(*     - 선점한 뒤 발행하기 전에 coupon-api 가 죽음                            *)
(*                                                                         *)
(* 설계                                                                     *)
(*   - 선점할 때 같은 Lua 스크립트에서 "발행 미확인" 목록(redisPending)에도 넣는다.  *)
(*   - 브로커 ack 를 받은 뒤에만 목록에서 뺀다. 그 사이에 죽으면 목록에 남는다.      *)
(*   - 복구 작업이 목록에 남은 선점을 골라 같은 메시지를 다시 발행한다. 이미 발행됐던   *)
(*     것이면 DB 가 중복을 무시한다 (R03).                                      *)
(*   - 복구 작업은 고른 자리를 replayed 로 표시한다. 아직 처리 중인 서버가 그 자리를   *)
(*     보상하지 못하게 하기 위해서다 (R03 의 재시도와 같은 규칙).                  *)
(*                                                                         *)
(* 단순화                                                                    *)
(*   - topic 은 발행된 이벤트의 집합으로 본다. 순서, 중복 메시지, 오프셋은 R01 과     *)
(*     R03 에서, DB 트랜잭션의 안쪽은 R04 에서 검증했다.                         *)
(*   - 회원 확인은 뺐다. 발행된 메시지가 DLT 로 가는 경우도 다루지 않는다.          *)
(*   - 복구 작업은 선점한 지 일정 시간이 지난 것만 고르지만, 명세는 언제든 고를 수      *)
(*     있다고 둔다. 시간 설정이 잘못돼도 안전하다는 뜻이다.                       *)
(*                                                                         *)
(* 설계 선택 상수                                                            *)
(*   RecoverPending TRUE : 복구 작업이 돈다                                   *)
(*                  FALSE: 복구 작업이 없다 (R04 까지의 설계)                   *)
(*   MarkOnClaim    TRUE : 고른 자리를 replayed 로 표시                        *)
(*                  FALSE: 표시하지 않음 (잘못된 설계)                          *)
(*   SettleAfterAck TRUE : 브로커 ack 뒤에만 목록에서 뺌                        *)
(*                  FALSE: 고르면서 바로 뺌 (잘못된 설계)                       *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    Limit,              \* 캠페인의 총 발급 한도
    PerMemberLimit,     \* 캠페인의 회원별 한도
    Users,              \* 발급을 요청하는 회원 집합
    RequestIds,         \* 클라이언트가 붙이는 요청 ID 집합. 회원마다 따로 센다
    Servers,            \* 동시에 요청을 처리하는 coupon-api 워커 집합
    Reconcilers,        \* 복구 작업을 도는 coupon-api 인스턴스 집합
    NoUser,             \* "처리 중인 사용자 없음"을 나타내는 모델 값
    NoRequest,          \* "처리 중인 요청 없음"을 나타내는 모델 값
    NoMessage,          \* "복구 중인 선점 없음"을 나타내는 모델 값
    MaxRequests,        \* 재시도를 포함해 도착하는 요청 수 상한 (모델 크기 제한)
    MaxPublishAttempts, \* Kafka 발행을 시도하는 최대 횟수
    MaxRedisDataLoss,   \* Redis 데이터 유실 장애가 일어나는 횟수 상한 (0 = 유실 없음)
    RecoverPending,     \* BOOLEAN, 위 설명 참고
    MarkOnClaim,        \* BOOLEAN, 위 설명 참고
    SettleAfterAck      \* BOOLEAN, 위 설명 참고

ASSUME
    /\ Limit \in Nat \ {0}
    /\ PerMemberLimit \in Nat \ {0}
    /\ Servers # {}
    /\ Reconcilers # {}
    /\ NoUser \notin Users
    /\ NoRequest \notin RequestIds
    /\ MaxRequests \in Nat
    /\ MaxPublishAttempts \in Nat \ {0}
    /\ MaxRedisDataLoss \in Nat
    /\ RecoverPending \in BOOLEAN
    /\ MarkOnClaim \in BOOLEAN
    /\ SettleAfterAck \in BOOLEAN

Slots  == 1..PerMemberLimit
NoSlot == 0

PCs == {"idle",     \* 요청 대기
        "reserve",  \* Redis 선점 시도
        "publish",  \* Kafka 발행
        "settle"}   \* 브로커 ack 를 받았고, 미확인 목록에서 뺄 차례

RecPCs == {"idle",    \* 미확인 목록 확인
           "publish", \* 고른 선점을 다시 발행
           "settle"}  \* 브로커 ack 를 받았고, 미확인 목록에서 뺄 차례

\* 발급 이벤트이자 발급 한 건
Messages == [user : Users, slot : Slots, id : RequestIds]

\* Redis 에 저장하는 선점 한 건
Reservations == [user : Users, slot : Slots, id : RequestIds, replayed : BOOLEAN]

VARIABLES
    \* coupon-api 요청 처리
    pc,             \* pc[s]      : 서버 s 의 처리 단계
    req,            \* req[s]     : 서버 s 가 처리 중인 회원
    reqId,          \* reqId[s]   : 서버 s 가 처리 중인 요청 ID
    reqSlot,        \* reqSlot[s] : 선점했거나 재사용한 자리
    replaying,      \* replaying[s] : 앞선 요청의 자리를 재사용했는가
    publishAttempts,\* publishAttempts[s] : 결과가 불확실하게 끝난 발행 시도 횟수
    requests,       \* 지금까지 도착한 요청 수
    \* coupon-api 복구 작업
    recPc,          \* recPc[c]   : 복구 작업 c 의 단계
    recMsg,         \* recMsg[c]  : 복구 중인 선점의 메시지
    \* Redis
    redisSlots,     \* 선점된 자리 집합 (Reservations)
    redisPending,   \* 발행이 확인되지 않은 선점 집합 (Messages)
    redisDataLosses,\* 지금까지 일어난 Redis 데이터 유실 횟수
    \* Kafka, DB
    topic,          \* 발행된 이벤트의 집합
    dbSlots         \* 발급 테이블의 행 집합 (Messages)

serverVars == <<pc, req, reqId, reqSlot, replaying, publishAttempts>>
recVars    == <<recPc, recMsg>>
redisVars  == <<redisSlots, redisPending, redisDataLosses>>
vars       == <<serverVars, requests, recVars, redisVars, topic, dbSlots>>

-----------------------------------------------------------------------------
TypeOK ==
    /\ pc        \in [Servers -> PCs]
    /\ req       \in [Servers -> Users \cup {NoUser}]
    /\ reqId     \in [Servers -> RequestIds \cup {NoRequest}]
    /\ reqSlot   \in [Servers -> Slots \cup {NoSlot}]
    /\ replaying \in [Servers -> BOOLEAN]
    /\ publishAttempts \in [Servers -> 0..MaxPublishAttempts]
    /\ requests \in 0..MaxRequests
    /\ recPc  \in [Reconcilers -> RecPCs]
    /\ recMsg \in [Reconcilers -> Messages \cup {NoMessage}]
    /\ redisSlots \subseteq Reservations
    /\ redisPending \subseteq Messages
    /\ redisDataLosses \in 0..MaxRedisDataLoss
    /\ topic \subseteq Messages
    /\ dbSlots \subseteq Messages

Init ==
    /\ pc        = [s \in Servers |-> "idle"]
    /\ req       = [s \in Servers |-> NoUser]
    /\ reqId     = [s \in Servers |-> NoRequest]
    /\ reqSlot   = [s \in Servers |-> NoSlot]
    /\ replaying = [s \in Servers |-> FALSE]
    /\ publishAttempts = [s \in Servers |-> 0]
    /\ requests = 0
    /\ recPc  = [c \in Reconcilers |-> "idle"]
    /\ recMsg = [c \in Reconcilers |-> NoMessage]
    /\ redisSlots = {}
    /\ redisPending = {}
    /\ redisDataLosses = 0
    /\ topic = {}
    /\ dbSlots = {}

Finish(s) ==
    /\ pc'        = [pc EXCEPT ![s] = "idle"]
    /\ req'       = [req EXCEPT ![s] = NoUser]
    /\ reqId'     = [reqId EXCEPT ![s] = NoRequest]
    /\ reqSlot'   = [reqSlot EXCEPT ![s] = NoSlot]
    /\ replaying' = [replaying EXCEPT ![s] = FALSE]
    /\ publishAttempts' = [publishAttempts EXCEPT ![s] = 0]

RecFinish(c) ==
    /\ recPc'  = [recPc EXCEPT ![c] = "idle"]
    /\ recMsg' = [recMsg EXCEPT ![c] = NoMessage]

FreeSlots(u) == Slots \ {r.slot : r \in {x \in redisSlots : x.user = u}}
MinOf(S)     == CHOOSE x \in S : \A y \in S : x <= y

\* 서버 s 가 지금 처리 중인 발급 이벤트
Message(s) == [user |-> req[s], slot |-> reqSlot[s], id |-> reqId[s]]

\* 선점 r 이 메시지 m 의 자리이고 같은 요청의 것인가
Holds(r, m) == r.user = m.user /\ r.slot = m.slot /\ r.id = m.id
Held(m)     == \E r \in redisSlots : Holds(r, m)

-----------------------------------------------------------------------------
(* coupon-api: 요청 처리. R03 과 같고, 미확인 목록을 함께 다룬다. *)

Request(s, u, id) ==
    /\ pc[s] = "idle"
    /\ requests < MaxRequests
    /\ requests' = requests + 1
    /\ pc'    = [pc EXCEPT ![s] = "reserve"]
    /\ req'   = [req EXCEPT ![s] = u]
    /\ reqId' = [reqId EXCEPT ![s] = id]
    /\ UNCHANGED <<reqSlot, replaying, publishAttempts, recVars, redisVars, topic, dbSlots>>

\* Redis Lua 스크립트: 하나의 원자 스텝. 새로 선점하면 미확인 목록에도 넣는다.
ReserveAtomic(s) ==
    /\ pc[s] = "reserve"
    /\ LET u    == req[s]
           mine == {r \in redisSlots : r.user = u /\ r.id = reqId[s]}
       IN
       IF mine # {}
         THEN LET r == CHOOSE x \in mine : TRUE IN
              /\ redisSlots' = (redisSlots \ {r}) \cup {[r EXCEPT !.replayed = TRUE]}
              /\ reqSlot' = [reqSlot EXCEPT ![s] = r.slot]
              /\ replaying' = [replaying EXCEPT ![s] = TRUE]
              /\ pc' = [pc EXCEPT ![s] = "publish"]
              /\ UNCHANGED <<req, reqId, publishAttempts, redisPending>>
       ELSE IF FreeSlots(u) = {} \/ Cardinality(redisSlots) >= Limit
         THEN /\ Finish(s)
              /\ UNCHANGED <<redisSlots, redisPending>>
         ELSE LET slot == MinOf(FreeSlots(u)) IN
              /\ redisSlots' = redisSlots \cup
                     {[user |-> u, slot |-> slot, id |-> reqId[s], replayed |-> FALSE]}
              /\ redisPending' = redisPending \cup {[user |-> u, slot |-> slot, id |-> reqId[s]]}
              /\ reqSlot' = [reqSlot EXCEPT ![s] = slot]
              /\ pc' = [pc EXCEPT ![s] = "publish"]
              /\ UNCHANGED <<req, reqId, replaying, publishAttempts>>
    /\ UNCHANGED <<requests, recVars, redisDataLosses, topic, dbSlots>>

\* Kafka 발행 성공: 브로커 ack 를 받음.
Publish(s) ==
    /\ pc[s] = "publish"
    /\ publishAttempts[s] < MaxPublishAttempts
    /\ topic' = topic \cup {Message(s)}
    /\ pc' = [pc EXCEPT ![s] = "settle"]
    /\ UNCHANGED <<req, reqId, reqSlot, replaying, publishAttempts, requests, recVars, redisVars, dbSlots>>

\* ack 를 받은 선점을 미확인 목록에서 뺀다. 그 요청이 아직 자리를 쥐고 있을 때만 뺀다.
\* Redis 오류로 빼지 못하면 ServerCrash 와 같다. 목록에 남아 한 번 더 발행될 뿐이다.
SettleReservation(s) ==
    /\ pc[s] = "settle"
    /\ redisPending' = IF Held(Message(s)) THEN redisPending \ {Message(s)} ELSE redisPending
    /\ Finish(s)
    /\ UNCHANGED <<requests, recVars, redisSlots, redisDataLosses, topic, dbSlots>>

\* Kafka 발행이 확실히 실패. 재사용된 적이 없는 자리면 선점과 미확인 목록을 함께 되돌린다.
PublishFailCompensate(s) ==
    /\ pc[s] = "publish"
    /\ publishAttempts[s] = 0
    /\ ~replaying[s]
    /\ LET mine == {r \in redisSlots : Holds(r, Message(s)) /\ ~r.replayed} IN
       /\ redisSlots' = redisSlots \ mine
       /\ redisPending' = IF mine # {} THEN redisPending \ {Message(s)} ELSE redisPending
    /\ Finish(s)
    /\ UNCHANGED <<requests, recVars, redisDataLosses, topic, dbSlots>>

\* 결과가 불확실한 발행 실패. 보상하지 않고 같은 메시지를 다시 발행한다.
PublishAmbiguousFailure(s) ==
    /\ pc[s] = "publish"
    /\ publishAttempts[s] < MaxPublishAttempts
    /\ \E written \in BOOLEAN :
          topic' = IF written THEN topic \cup {Message(s)} ELSE topic
    /\ publishAttempts' = [publishAttempts EXCEPT ![s] = @ + 1]
    /\ UNCHANGED <<pc, req, reqId, reqSlot, replaying, requests, recVars, redisVars, dbSlots>>

\* 선점을 유지한 채 발행을 포기 (PUBLISH_PENDING). 미확인 목록에 남아 복구 작업이 이어받는다.
PublishGiveUp(s) ==
    /\ pc[s] = "publish"
    /\ publishAttempts[s] > 0 \/ replaying[s]
    /\ Finish(s)
    /\ UNCHANGED <<requests, recVars, redisVars, topic, dbSlots>>

\* coupon-api 인스턴스가 처리 도중 죽음. 선점과 미확인 목록은 남는다.
ServerCrash(s) ==
    /\ pc[s] # "idle"
    /\ Finish(s)
    /\ UNCHANGED <<requests, recVars, redisVars, topic, dbSlots>>

-----------------------------------------------------------------------------
(* coupon-api: 복구 작업 *)

\* Redis Lua 스크립트: 미확인 목록에서 선점 하나를 고르고 replayed 로 표시한다. 하나의 원자 스텝.
\* 자리가 이미 없으면(Redis 유실) 목록에서만 뺀다. 여러 인스턴스가 같은 것을 골라도 된다.
ClaimPending(c) ==
    /\ RecoverPending
    /\ recPc[c] = "idle"
    /\ \E m \in redisPending :
         IF Held(m)
           THEN /\ redisSlots' = IF MarkOnClaim
                       THEN {IF Holds(r, m) THEN [r EXCEPT !.replayed = TRUE] ELSE r : r \in redisSlots}
                       ELSE redisSlots
                /\ redisPending' = IF SettleAfterAck THEN redisPending ELSE redisPending \ {m}
                /\ recPc'  = [recPc EXCEPT ![c] = "publish"]
                /\ recMsg' = [recMsg EXCEPT ![c] = m]
           ELSE /\ redisPending' = redisPending \ {m}
                /\ UNCHANGED <<redisSlots, recVars>>
    /\ UNCHANGED <<serverVars, requests, redisDataLosses, topic, dbSlots>>

\* 고른 선점의 메시지를 다시 발행하고 브로커 ack 를 받음.
RepublishPending(c) ==
    /\ recPc[c] = "publish"
    /\ topic' = topic \cup {recMsg[c]}
    /\ recPc' = [recPc EXCEPT ![c] = "settle"]
    /\ UNCHANGED <<serverVars, requests, recMsg, redisVars, dbSlots>>

\* ack 를 받은 선점을 미확인 목록에서 뺀다.
SettlePending(c) ==
    /\ recPc[c] = "settle"
    /\ redisPending' = IF Held(recMsg[c]) THEN redisPending \ {recMsg[c]} ELSE redisPending
    /\ RecFinish(c)
    /\ UNCHANGED <<serverVars, requests, redisSlots, redisDataLosses, topic, dbSlots>>

\* 장애: 다시 발행하지 못했거나(기록됐을 수도 있음), 복구 작업이 도중에 죽음.
\* 보상하지 않는다. 미확인 목록에 남아 있으므로 다음 번에 다시 고른다.
RecoverFail(c) ==
    /\ recPc[c] # "idle"
    /\ \E written \in BOOLEAN :
          topic' = IF written THEN topic \cup {recMsg[c]} ELSE topic
    /\ RecFinish(c)
    /\ UNCHANGED <<serverVars, requests, redisVars, dbSlots>>

-----------------------------------------------------------------------------
(* Redis 장애 *)

\* Redis 가 선점과 미확인 목록의 일부를 잃는다.
RedisDataLoss ==
    /\ redisDataLosses < MaxRedisDataLoss
    /\ \E slotsLeft \in SUBSET redisSlots, pendingLeft \in SUBSET redisPending :
          /\ redisSlots' = slotsLeft
          /\ redisPending' = pendingLeft
    /\ redisDataLosses' = redisDataLosses + 1
    /\ UNCHANGED <<serverVars, requests, recVars, topic, dbSlots>>

-----------------------------------------------------------------------------
(* coupon-consumer *)

\* 발행된 이벤트를 DB 에 저장한다. 중복이나 한도 초과로 거절된 이벤트는 dbSlots 를 바꾸지 않는다.
ConsumeAndInsert(m) ==
    /\ m \in topic
    /\ ~\E d \in dbSlots : d.user = m.user /\ (d.slot = m.slot \/ d.id = m.id)
    /\ Cardinality(dbSlots) < Limit
    /\ dbSlots' = dbSlots \cup {m}
    /\ UNCHANGED <<serverVars, requests, recVars, redisVars, topic>>

-----------------------------------------------------------------------------
Next ==
    \/ \E s \in Servers, u \in Users, id \in RequestIds : Request(s, u, id)
    \/ \E s \in Servers :
          \/ ReserveAtomic(s)
          \/ Publish(s)
          \/ SettleReservation(s)
          \/ PublishFailCompensate(s)
          \/ PublishAmbiguousFailure(s)
          \/ PublishGiveUp(s)
          \/ ServerCrash(s)
    \/ \E c \in Reconcilers :
          \/ ClaimPending(c)
          \/ RepublishPending(c)
          \/ SettlePending(c)
          \/ RecoverFail(c)
    \/ RedisDataLoss
    \/ \E m \in topic : ConsumeAndInsert(m)

\* 공정성: 복구 작업은 계속 돌고, 발행과 목록 정리는 몇 번을 실패하더라도 영원히 실패하지는 않는다
\* (Kafka 와 Redis 는 언젠가 복구된다). 컨슈머도 멈추지 않는다.
\* 요청을 처리하는 서버와 클라이언트의 재시도에는 아무것도 가정하지 않는다.
Fairness ==
    /\ \A c \in Reconcilers :
          /\ WF_vars(ClaimPending(c))
          /\ SF_vars(RepublishPending(c))
          /\ SF_vars(SettlePending(c))
    /\ \A m \in Messages : WF_vars(ConsumeAndInsert(m))

Spec == Init /\ [][Next]_vars /\ Fairness

\* 안전성만 검사하는 모델의 대칭 축소용. 진행성(ReservationsSettle)을 검사할 때는 쓰면 안 된다.
Symmetry == Permutations(Servers) \cup Permutations(Reconcilers)
            \cup Permutations(Users) \cup Permutations(RequestIds)

-----------------------------------------------------------------------------
(* 안전성 (Safety) *)

\* ★ 핵심 성질: 선점은 모두 행방을 안다. 이미 발행됐거나, 미확인 목록에 남아 있다.
\* (Redis 유실이 없었던 동안)
NoStrandedReservation ==
    redisDataLosses = 0 =>
        \A r \in redisSlots : \E m \in topic \cup redisPending : Holds(r, m)

\* 미확인 목록에는 지금 선점된 자리만 있다. (Redis 유실이 없었던 동안)
PendingOnlyReserved ==
    redisDataLosses = 0 => \A m \in redisPending : Held(m)

\* 토픽의 메시지는 모두 그 요청이 선점한 자리의 것이다. 복구가 보상과 엇갈리면 깨진다.
\* (Redis 유실이 없었던 동안)
TopicOnlyReserved ==
    redisDataLosses = 0 => \A m \in topic : Held(m)

\* 복구가 섞여도 R01 ~ R03 의 성질이 지켜진다.
NoOverIssuance     == Cardinality(dbSlots) <= Limit
RedisNoOverReserve == Cardinality(redisSlots) <= Limit
MemberLimit        == \A u \in Users : Cardinality({d \in dbSlots : d.user = u}) <= PerMemberLimit
OneIssuePerRequest ==
    \A a, b \in dbSlots : (a.user = b.user /\ a.id = b.id) => a = b

(* 진행성 (Liveness) *)

\* ★ 핵심 성질: 클라이언트가 재시도하지 않아도, 선점은 언젠가 쿠폰이 되거나 되돌려진다.
\* (Redis 유실이 없는 모델에서만 검사한다)
ReservationsSettle ==
    \A m \in Messages : Held(m) ~> (m \in dbSlots \/ ~Held(m))

=============================================================================
