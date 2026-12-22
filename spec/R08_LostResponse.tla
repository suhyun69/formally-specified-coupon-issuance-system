-------------------------- MODULE R08_LostResponse --------------------------
(***************************************************************************)
(* R08 : 장애 복구 - 발급 완료 후 응답 유실 시 기존 결과 반환                      *)
(*                                                                         *)
(* 문제                                                                     *)
(*   - 쿠폰이 발급된 뒤 응답이 유실되면 클라이언트는 같은 요청 ID 로 재시도한다.         *)
(*   - 재시도는 Redis 의 선점 기록으로 알아본다(R03). 그런데 Redis 가 기록을 잃었으면     *)
(*     매진, 종료 등으로 거절하고, Kafka 가 멈췄으면 발행 실패로 답한다. 둘 다 이미       *)
(*     발급된 결과와 다르다.                                                   *)
(*                                                                         *)
(* 설계                                                                     *)
(*   - "발급됨"이 아닌 답을 하기 직전에 발급의 원본인 DB 에서 같은 요청의 쿠폰을 찾는다.   *)
(*     있으면 "발급됨"으로 답한다. 발급된 행은 지워지지 않으므로, 요청이 도착할 때 있던     *)
(*     쿠폰은 반드시 찾는다.                                                    *)
(*   - DB 를 확인하지 못하면 거절하지 않고 "확인할 수 없음"으로 답해 재시도하게 한다.       *)
(*   - 회원이 아니라 요청 ID 로 찾는다. 다른 요청으로 받은 쿠폰은 이 요청의 결과가 아니다.   *)
(*                                                                         *)
(* 단순화                                                                    *)
(*   - 기간 종료, 중지, 자격 변경처럼 새 선점을 막는 일은 open = FALSE 하나로 줄였다.     *)
(*     각각의 판정은 R05 ~ R07 에서 검증했다.                                    *)
(*   - "발급 완료"는 DB 에 쿠폰이 저장된 것이다. topic 은 R05 와 같다.              *)
(*                                                                         *)
(* 설계 선택 상수                                                            *)
(*   LookupBy "request" : 요청 ID 로 찾음                                   *)
(*            "user"    : 회원의 아무 쿠폰이나 찾음 (잘못된 설계)                  *)
(*            "none"    : 찾지 않음 (R07 까지의 설계)                          *)
(*   UnavailableOnLookupFail TRUE : 찾지 못하면(장애) "확인할 수 없음"           *)
(*                           FALSE: 원래 답을 그대로 함 (잘못된 설계)            *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    Limit,              \* 캠페인의 총 발급 한도
    PerMemberLimit,     \* 캠페인의 회원별 한도
    Users,              \* 발급을 요청하는 회원 집합
    RequestIds,         \* 클라이언트가 붙이는 요청 ID 집합. 회원마다 따로 센다
    Servers,            \* 동시에 요청을 처리하는 coupon-api 워커 집합
    NoUser,             \* "처리 중인 사용자 없음"을 나타내는 모델 값
    NoRequest,          \* "처리 중인 요청 없음"을 나타내는 모델 값
    MaxRequests,        \* 재시도를 포함해 도착하는 요청 수 상한 (모델 크기 제한)
    MaxRedisDataLoss,   \* Redis 데이터 유실 장애가 일어나는 횟수 상한 (0 = 유실 없음)
    LookupBy,               \* 위 설명 참고
    UnavailableOnLookupFail \* BOOLEAN, 위 설명 참고

ASSUME
    /\ Limit \in Nat \ {0}
    /\ PerMemberLimit \in Nat \ {0}
    /\ Servers # {}
    /\ NoUser \notin Users
    /\ NoRequest \notin RequestIds
    /\ MaxRequests \in Nat
    /\ MaxRedisDataLoss \in Nat
    /\ LookupBy \in {"request", "user", "none"}
    /\ UnavailableOnLookupFail \in BOOLEAN

Slots  == 1..PerMemberLimit
NoSlot == 0

PCs == {"idle",    \* 요청 대기
        "reserve", \* Redis 선점 시도
        "publish", \* Kafka 발행
        "lookup",  \* "발급됨"이 아닌 답을 하기 전에 DB 확인
        "answer"}  \* 응답을 보냄

\* 요청 하나에 하는 답
Outcomes == {"none",        \* 아직 정해지지 않음
             "issued",      \* 발급됨
             "pending",     \* 선점은 했지만 발행을 확인하지 못함
             "failed",      \* 발행 실패. 선점을 되돌림
             "rejected",    \* 매진, 회원별 한도, 종료, 중지, 자격 없음
             "unavailable"} \* 확인할 수 없음. 재시도해야 함

\* 발급 이벤트이자 발급 한 건
Messages == [user : Users, slot : Slots, id : RequestIds]

\* Redis 에 저장하는 선점 한 건
Reservations == [user : Users, slot : Slots, id : RequestIds, replayed : BOOLEAN]

VARIABLES
    open,           \* 새로 발급할 수 있는 캠페인인가
    \* coupon-api
    pc,             \* pc[s]       : 서버 s 의 처리 단계
    req,            \* req[s]      : 서버 s 가 처리 중인 회원
    reqId,          \* reqId[s]    : 서버 s 가 처리 중인 요청 ID
    reqSlot,        \* reqSlot[s]  : 선점했거나 재사용한 자리
    replaying,      \* replaying[s]: 앞선 요청의 자리를 재사용했는가
    outcome,        \* outcome[s]  : 이 요청에 할 답
    \* Redis
    redisSlots,     \* 선점된 자리 집합 (Reservations)
    \* Kafka, DB
    topic,          \* 발행된 이벤트의 집합
    dbSlots,        \* 발급 테이블의 행 집합 (Messages)
    \* 모델 전용
    issuedBefore,   \* issuedBefore[s] : 요청이 도착할 때 이미 발급돼 있었는가
    lookupFailed,   \* lookupFailed[s] : DB 확인에 실패했는가
    requests,       \* 지금까지 도착한 요청 수
    redisDataLosses \* 지금까지 일어난 Redis 데이터 유실 횟수

serverVars == <<pc, req, reqId, reqSlot, replaying, outcome>>
ghostVars  == <<issuedBefore, lookupFailed>>
countVars  == <<requests, redisDataLosses>>
vars == <<open, serverVars, redisSlots, topic, dbSlots, ghostVars, countVars>>

-----------------------------------------------------------------------------
TypeOK ==
    /\ open \in BOOLEAN
    /\ pc        \in [Servers -> PCs]
    /\ req       \in [Servers -> Users \cup {NoUser}]
    /\ reqId     \in [Servers -> RequestIds \cup {NoRequest}]
    /\ reqSlot   \in [Servers -> Slots \cup {NoSlot}]
    /\ replaying \in [Servers -> BOOLEAN]
    /\ outcome   \in [Servers -> Outcomes]
    /\ redisSlots \subseteq Reservations
    /\ topic \subseteq Messages
    /\ dbSlots \subseteq Messages
    /\ issuedBefore \in [Servers -> BOOLEAN]
    /\ lookupFailed \in [Servers -> BOOLEAN]
    /\ requests \in 0..MaxRequests
    /\ redisDataLosses \in 0..MaxRedisDataLoss

Init ==
    /\ open = TRUE
    /\ pc        = [s \in Servers |-> "idle"]
    /\ req       = [s \in Servers |-> NoUser]
    /\ reqId     = [s \in Servers |-> NoRequest]
    /\ reqSlot   = [s \in Servers |-> NoSlot]
    /\ replaying = [s \in Servers |-> FALSE]
    /\ outcome   = [s \in Servers |-> "none"]
    /\ redisSlots = {}
    /\ topic = {}
    /\ dbSlots = {}
    /\ issuedBefore = [s \in Servers |-> FALSE]
    /\ lookupFailed = [s \in Servers |-> FALSE]
    /\ requests = 0
    /\ redisDataLosses = 0

Finish(s) ==
    /\ pc'           = [pc EXCEPT ![s] = "idle"]
    /\ req'          = [req EXCEPT ![s] = NoUser]
    /\ reqId'        = [reqId EXCEPT ![s] = NoRequest]
    /\ reqSlot'      = [reqSlot EXCEPT ![s] = NoSlot]
    /\ replaying'    = [replaying EXCEPT ![s] = FALSE]
    /\ outcome'      = [outcome EXCEPT ![s] = "none"]
    /\ issuedBefore' = [issuedBefore EXCEPT ![s] = FALSE]
    /\ lookupFailed' = [lookupFailed EXCEPT ![s] = FALSE]

\* 답을 정한다. "발급됨"이 아니면 먼저 DB 를 확인한다.
Decide(s, result) ==
    /\ outcome' = [outcome EXCEPT ![s] = result]
    /\ pc' = [pc EXCEPT ![s] = IF result = "issued" \/ LookupBy = "none" THEN "answer" ELSE "lookup"]

FreeSlots(u) == Slots \ {r.slot : r \in {x \in redisSlots : x.user = u}}
MinOf(S)     == CHOOSE x \in S : \A y \in S : x <= y

\* 서버 s 가 지금 처리 중인 발급 이벤트
Message(s) == [user |-> req[s], slot |-> reqSlot[s], id |-> reqId[s]]
MessageOf(r) == [user |-> r.user, slot |-> r.slot, id |-> r.id]

\* 서버 s 의 요청이 앞서 선점한 자리
Mine(s) == {r \in redisSlots : r.user = req[s] /\ r.id = reqId[s]}

\* 요청 id 의 쿠폰이 DB 에 있는가
Issued(u, id) == \E d \in dbSlots : d.user = u /\ d.id = id

-----------------------------------------------------------------------------
\* 기간이 끝나거나, 중지되거나, 회원이 자격을 잃는다.
CloseCampaign ==
    /\ open
    /\ open' = FALSE
    /\ UNCHANGED <<serverVars, redisSlots, topic, dbSlots, ghostVars, countVars>>

-----------------------------------------------------------------------------
(* coupon-api *)

\* 새 요청이거나, 응답을 받지 못한 클라이언트의 재시도다.
Request(s, u, id) ==
    /\ pc[s] = "idle"
    /\ requests < MaxRequests
    /\ requests' = requests + 1
    /\ pc'    = [pc EXCEPT ![s] = "reserve"]
    /\ req'   = [req EXCEPT ![s] = u]
    /\ reqId' = [reqId EXCEPT ![s] = id]
    /\ issuedBefore' = [issuedBefore EXCEPT ![s] = Issued(u, id)]
    /\ UNCHANGED <<open, reqSlot, replaying, outcome, redisSlots, topic, dbSlots, lookupFailed, redisDataLosses>>

\* Redis Lua 스크립트: 하나의 원자 스텝
ReserveAtomic(s) ==
    /\ pc[s] = "reserve"
    /\ LET u == req[s] IN
       IF Mine(s) # {}
         THEN LET r == CHOOSE x \in Mine(s) : TRUE IN
              /\ redisSlots' = (redisSlots \ {r}) \cup {[r EXCEPT !.replayed = TRUE]}
              /\ reqSlot' = [reqSlot EXCEPT ![s] = r.slot]
              /\ replaying' = [replaying EXCEPT ![s] = TRUE]
              /\ pc' = [pc EXCEPT ![s] = "publish"]
              /\ UNCHANGED outcome
       ELSE IF ~open \/ FreeSlots(u) = {} \/ Cardinality(redisSlots) >= Limit
         THEN /\ Decide(s, "rejected")
              /\ UNCHANGED <<redisSlots, reqSlot, replaying>>
         ELSE LET slot == MinOf(FreeSlots(u)) IN
              /\ redisSlots' = redisSlots \cup
                     {[user |-> u, slot |-> slot, id |-> reqId[s], replayed |-> FALSE]}
              /\ reqSlot' = [reqSlot EXCEPT ![s] = slot]
              /\ pc' = [pc EXCEPT ![s] = "publish"]
              /\ UNCHANGED <<replaying, outcome>>
    /\ UNCHANGED <<open, req, reqId, topic, dbSlots, ghostVars, countVars>>

\* Kafka 발행 성공
Publish(s) ==
    /\ pc[s] = "publish"
    /\ topic' = topic \cup {Message(s)}
    /\ Decide(s, "issued")
    /\ UNCHANGED <<open, req, reqId, reqSlot, replaying, redisSlots, dbSlots, ghostVars, countVars>>

\* Kafka 발행이 확실히 실패. 재사용된 적이 없는 자리만 되돌린다 (R03).
PublishFailCompensate(s) ==
    /\ pc[s] = "publish"
    /\ ~replaying[s]
    /\ redisSlots' = {r \in redisSlots : ~(MessageOf(r) = Message(s) /\ ~r.replayed)}
    /\ Decide(s, "failed")
    /\ UNCHANGED <<open, req, reqId, reqSlot, replaying, topic, dbSlots, ghostVars, countVars>>

\* 발행을 포기한다. 선점은 남는다. 이미 발행됐을 수도 있다.
PublishGiveUp(s) ==
    /\ pc[s] = "publish"
    /\ topic' \in {topic, topic \cup {Message(s)}}
    /\ Decide(s, "pending")
    /\ UNCHANGED <<open, req, reqId, reqSlot, replaying, redisSlots, dbSlots, ghostVars, countVars>>

\* DB 에서 같은 요청의 쿠폰을 찾는다.
LookupResult(s) ==
    /\ pc[s] = "lookup"
    /\ LET found == IF LookupBy = "user" THEN \E d \in dbSlots : d.user = req[s]
                                         ELSE Issued(req[s], reqId[s])
       IN outcome' = IF found THEN [outcome EXCEPT ![s] = "issued"] ELSE outcome
    /\ pc' = [pc EXCEPT ![s] = "answer"]
    /\ UNCHANGED <<open, req, reqId, reqSlot, replaying, redisSlots, topic, dbSlots, ghostVars, countVars>>

\* 장애: DB 를 확인하지 못한다. "pending" 은 재시도를 막지 않는 사실이므로 그대로 답한다.
LookupFail(s) ==
    /\ pc[s] = "lookup"
    /\ outcome' = IF UnavailableOnLookupFail /\ outcome[s] # "pending"
                    THEN [outcome EXCEPT ![s] = "unavailable"] ELSE outcome
    /\ lookupFailed' = [lookupFailed EXCEPT ![s] = TRUE]
    /\ pc' = [pc EXCEPT ![s] = "answer"]
    /\ UNCHANGED <<open, req, reqId, reqSlot, replaying, redisSlots, topic, dbSlots, issuedBefore, countVars>>

\* 응답이 클라이언트에 도착한다. 성질은 응답을 보내는 상태(pc = "answer")에서 확인한다.
Answer(s) ==
    /\ pc[s] = "answer"
    /\ Finish(s)
    /\ UNCHANGED <<open, redisSlots, topic, dbSlots, countVars>>

\* 장애: 어느 단계에서든 서버가 죽거나 응답이 유실된다. 클라이언트는 결과를 모른다.
\* 응답을 보낸 뒤의 유실은 Answer 와 다음 상태가 같고, 클라이언트가 재시도하는 것(Request)으로 나타난다.
ServerCrash(s) ==
    /\ pc[s] \in {"reserve", "publish", "lookup"}
    /\ Finish(s)
    /\ UNCHANGED <<open, redisSlots, topic, dbSlots, countVars>>

\* 복구 작업이 남은 선점을 다시 발행한다 (R04.5).
RepublishPending(r) ==
    /\ r \in redisSlots
    /\ redisSlots' = (redisSlots \ {r}) \cup {[r EXCEPT !.replayed = TRUE]}
    /\ topic' = topic \cup {MessageOf(r)}
    /\ UNCHANGED <<open, serverVars, dbSlots, ghostVars, countVars>>

\* 장애: Redis 가 선점의 일부를 잃는다.
RedisDataLoss ==
    /\ redisDataLosses < MaxRedisDataLoss
    /\ \E left \in SUBSET redisSlots : redisSlots' = left
    /\ redisDataLosses' = redisDataLosses + 1
    /\ UNCHANGED <<open, serverVars, topic, dbSlots, ghostVars, requests>>

-----------------------------------------------------------------------------
(* coupon-consumer: 발행된 이벤트를 DB 에 저장한다. 중복과 한도 초과는 거절한다. *)

ConsumeAndInsert(m) ==
    /\ m \in topic
    /\ ~\E d \in dbSlots : d.user = m.user /\ (d.slot = m.slot \/ d.id = m.id)
    /\ Cardinality(dbSlots) < Limit
    /\ dbSlots' = dbSlots \cup {m}
    /\ UNCHANGED <<open, serverVars, redisSlots, topic, ghostVars, countVars>>

-----------------------------------------------------------------------------
Next ==
    \/ CloseCampaign
    \/ \E s \in Servers, u \in Users, id \in RequestIds : Request(s, u, id)
    \/ \E s \in Servers :
          \/ ReserveAtomic(s)
          \/ Publish(s)
          \/ PublishFailCompensate(s)
          \/ PublishGiveUp(s)
          \/ LookupResult(s)
          \/ LookupFail(s)
          \/ Answer(s)
          \/ ServerCrash(s)
    \/ \E r \in redisSlots : RepublishPending(r)
    \/ RedisDataLoss
    \/ \E m \in topic : ConsumeAndInsert(m)

Spec == Init /\ [][Next]_vars

\* 이름만 다른 상태를 하나로 보는 대칭 축소.
Symmetry == Permutations(Servers) \cup Permutations(Users) \cup Permutations(RequestIds)

-----------------------------------------------------------------------------
\* ★ 핵심 성질: 도착할 때 이미 발급돼 있던 요청에는 "발급됨"으로 답한다. DB 확인에 실패한 때만 예외다.
ExistingResultReturned ==
    \A s \in Servers :
        (pc[s] = "answer" /\ issuedBefore[s] /\ ~lookupFailed[s]) => outcome[s] = "issued"

\* ★ 핵심 성질: DB 확인에 실패했더라도, 이미 발급된 요청에 발급되지 않았다고 답하지 않는다.
IssuedNeverDenied ==
    \A s \in Servers :
        (pc[s] = "answer" /\ issuedBefore[s]) => outcome[s] \notin {"rejected", "failed"}

\* "발급됨"은 바로 이 요청의 이벤트가 발행됐거나 저장됐을 때만 답한다.
IssuedAnswerTrue ==
    \A s \in Servers :
        (pc[s] = "answer" /\ outcome[s] = "issued") =>
            \E m \in topic \cup dbSlots : m.user = req[s] /\ m.id = reqId[s]

\* 재시도와 장애가 섞여도 R01 ~ R03 의 성질이 지켜진다.
NoOverIssuance     == Cardinality(dbSlots) <= Limit
RedisNoOverReserve == Cardinality(redisSlots) <= Limit
MemberLimit        == \A u \in Users : Cardinality({d \in dbSlots : d.user = u}) <= PerMemberLimit
OneIssuePerRequest ==
    \A a, b \in dbSlots : (a.user = b.user /\ a.id = b.id) => a = b

=============================================================================
