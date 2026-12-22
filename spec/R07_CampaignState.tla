------------------------- MODULE R07_CampaignState -------------------------
(***************************************************************************)
(* R07 : 캠페인 상태 검증 - 일시 중지 및 종료된 캠페인 발급 금지                    *)
(*                                                                         *)
(* 규칙                                                                     *)
(*   - 진행 중(active)인 캠페인만 새로 발급한다. 일시 중지(paused)는 재개할 수 있고,   *)
(*     종료(ended)는 되돌릴 수 없다.                                          *)
(*   - 중지·종료 요청이 성공으로 응답한 뒤에는 새 자리가 하나도 선점되지 않는다.         *)
(*   - 그 전에 선점한 요청은 재시도, 복구, DB 저장까지 끝까지 발급한다.               *)
(*                                                                         *)
(* 설계: 임대(lease)                                                         *)
(*   - 상태의 원본은 DB 다. coupon-api 가 읽은 상태는 Lease 시간 동안만 유효하다.     *)
(*   - 유효 시간은 상태를 읽기 "전"의 Redis 시각부터 세고, 선점과 같은 원자 스텝에서      *)
(*     Redis 시계로 확인한다. 응답이 늦거나 서버가 멈췄다 깨어나도 만료를 넘길 수 없다.    *)
(*   - 중지·종료는 DB 에 저장한 뒤 Lease 만큼 기다렸다가 응답한다. 저장 전에 읽은 상태는   *)
(*     그때까지 모두 만료된다.                                                 *)
(*                                                                         *)
(* 단순화                                                                    *)
(*   - 시작한 캠페인만 다룬다. topic 과 RepublishPending 은 R05 와 같다.          *)
(*   - now 는 Redis 시계다. coupon-consumer 가 기다리는 시간도 같은 빠르기로 흐른다.   *)
(*                                                                         *)
(* 설계 선택 상수                                                            *)
(*   StateCheck   "lease"    : 위 설계                                      *)
(*                "readOnce" : 요청마다 읽지만 유효 시간이 없음 (잘못된 설계)         *)
(*                "cached"   : 시작한 캠페인을 계속 캐시 (R06 까지의 설계)           *)
(*   LeaseFromReadStart TRUE : 유효 시간을 읽기 전부터 셈                      *)
(*                      FALSE: 읽은 뒤부터 셈 (잘못된 설계)                     *)
(*   WaitForLease TRUE : 임대가 만료될 때까지 기다렸다가 응답                     *)
(*                FALSE: DB 에 저장하고 바로 응답 (잘못된 설계)                   *)
(*   ReplayWhenStopped TRUE : 멈춘 뒤에도 앞서 선점한 자리는 재사용               *)
(*                     FALSE: 선점 기록을 보지 않고 거절 (잘못된 설계)             *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    Limit,              \* 캠페인의 총 발급 한도
    PerMemberLimit,     \* 캠페인의 회원별 한도
    Users,              \* 발급을 요청하는 회원 집합
    RequestIds,         \* 클라이언트가 붙이는 요청 ID 집합. 회원마다 따로 센다
    Servers,            \* 동시에 요청을 처리하는 coupon-api 워커 집합
    Lease,              \* 읽은 상태가 유효한 시간
    NoUser,             \* "처리 중인 사용자 없음"을 나타내는 모델 값
    NoRequest,          \* "처리 중인 요청 없음"을 나타내는 모델 값
    MaxTime,            \* 모델이 다루는 마지막 시각 (모델 크기 제한)
    MaxRequests,        \* 재시도를 포함해 도착하는 요청 수 상한 (모델 크기 제한)
    MaxStateChanges,    \* 상태가 바뀌는 횟수 상한 (모델 크기 제한)
    MaxRedisDataLoss,   \* Redis 데이터 유실 장애가 일어나는 횟수 상한 (0 = 유실 없음)
    StateCheck,         \* 위 설명 참고
    LeaseFromReadStart, \* BOOLEAN, 위 설명 참고
    WaitForLease,       \* BOOLEAN, 위 설명 참고
    ReplayWhenStopped   \* BOOLEAN, 위 설명 참고

ASSUME
    /\ Limit \in Nat \ {0}
    /\ PerMemberLimit \in Nat \ {0}
    /\ Servers # {}
    /\ Lease \in Nat \ {0}
    /\ NoUser \notin Users
    /\ NoRequest \notin RequestIds
    /\ MaxTime \in Nat
    /\ MaxRequests \in Nat
    /\ MaxStateChanges \in Nat
    /\ MaxRedisDataLoss \in Nat
    /\ StateCheck \in {"lease", "readOnce", "cached"}
    /\ LeaseFromReadStart \in BOOLEAN
    /\ WaitForLease \in BOOLEAN
    /\ ReplayWhenStopped \in BOOLEAN

Slots  == 1..PerMemberLimit
NoSlot == 0

CampaignStates == {"active", "paused", "ended"}

PCs == {"idle",      \* 요청 대기
        "renew",     \* 상태를 읽기 전에 Redis 시각을 적음
        "readState", \* coupon-consumer 가 DB 에서 상태를 읽음
        "receive",   \* 상태 응답이 도착함. 읽은 뒤 도착하기까지 시간이 걸릴 수 있음
        "reserve",   \* Redis 선점 시도
        "publish"}   \* Kafka 발행

\* 발급 이벤트이자 발급 한 건
Messages == [user : Users, slot : Slots, id : RequestIds]

\* Redis 에 저장하는 선점 한 건
Reservations == [user : Users, slot : Slots, id : RequestIds, replayed : BOOLEAN]

VARIABLES
    now,            \* Redis 시계의 지금 시각
    \* coupon-consumer 의 캠페인
    campaignState,  \* DB 에 저장된 캠페인 상태
    stoppedAt,      \* 마지막으로 진행을 멈춘 시각
    stopConfirmed,  \* 중지·종료 요청이 성공으로 응답했는가
    \* coupon-api
    pc,             \* pc[s]       : 서버 s 의 처리 단계
    req,            \* req[s]      : 서버 s 가 처리 중인 회원
    reqId,          \* reqId[s]    : 서버 s 가 처리 중인 요청 ID
    reqSlot,        \* reqSlot[s]  : 선점했거나 재사용한 자리
    replaying,      \* replaying[s]: 앞선 요청의 자리를 재사용했는가
    readFrom,       \* readFrom[s] : 상태를 읽기 시작한 시각
    answer,         \* answer[s]   : 아직 도착하지 않은 응답에 담긴 상태
    lease,          \* lease[s]    : 읽은 상태와 만료 시각. 다음 요청도 다시 쓴다
    \* Redis
    redisSlots,     \* 선점된 자리 집합 (Reservations)
    \* Kafka, DB
    topic,          \* 발행된 이벤트의 집합
    dbSlots,        \* 발급 테이블의 행 집합 (Messages)
    \* 모델 전용
    reservedOpen,   \* 멈췄다고 응답하기 전에 새 자리를 선점한 요청의 집합
    reservedStopped,\* 멈췄다고 응답한 뒤에 새 자리를 선점한 적이 있는가
    falseRejection, \* 자리를 쥐고 있는 요청을 거절한 적이 있는가
    requests,       \* 지금까지 도착한 요청 수
    stateChanges,   \* 지금까지 상태가 바뀐 횟수
    redisDataLosses \* 지금까지 일어난 Redis 데이터 유실 횟수

stateVars  == <<campaignState, stoppedAt, stopConfirmed>>
serverVars == <<pc, req, reqId, reqSlot, replaying>>
leaseVars  == <<readFrom, answer, lease>>
ghostVars  == <<reservedOpen, reservedStopped, falseRejection>>
countVars  == <<requests, stateChanges, redisDataLosses>>
vars == <<now, stateVars, serverVars, leaseVars, redisSlots, topic, dbSlots, ghostVars, countVars>>

-----------------------------------------------------------------------------
TypeOK ==
    /\ now       \in 0..MaxTime
    /\ campaignState \in CampaignStates
    /\ stoppedAt \in 0..MaxTime
    /\ stopConfirmed \in BOOLEAN
    /\ pc        \in [Servers -> PCs]
    /\ req       \in [Servers -> Users \cup {NoUser}]
    /\ reqId     \in [Servers -> RequestIds \cup {NoRequest}]
    /\ reqSlot   \in [Servers -> Slots \cup {NoSlot}]
    /\ replaying \in [Servers -> BOOLEAN]
    /\ readFrom  \in [Servers -> 0..MaxTime]
    /\ answer    \in [Servers -> CampaignStates]
    /\ lease     \in [Servers -> [state : CampaignStates, until : 0..(MaxTime + Lease)]]
    /\ redisSlots \subseteq Reservations
    /\ topic \subseteq Messages
    /\ dbSlots \subseteq Messages
    /\ reservedOpen \subseteq [user : Users, id : RequestIds]
    /\ reservedStopped \in BOOLEAN
    /\ falseRejection \in BOOLEAN
    /\ requests \in 0..MaxRequests
    /\ stateChanges \in 0..MaxStateChanges
    /\ redisDataLosses \in 0..MaxRedisDataLoss

Init ==
    /\ now = 0
    /\ campaignState = "active"
    /\ stoppedAt = 0
    /\ stopConfirmed = FALSE
    /\ pc        = [s \in Servers |-> "idle"]
    /\ req       = [s \in Servers |-> NoUser]
    /\ reqId     = [s \in Servers |-> NoRequest]
    /\ reqSlot   = [s \in Servers |-> NoSlot]
    /\ replaying = [s \in Servers |-> FALSE]
    /\ readFrom  = [s \in Servers |-> 0]
    /\ answer    = [s \in Servers |-> "active"]
    /\ lease     = [s \in Servers |-> [state |-> "active", until |-> 0]]
    /\ redisSlots = {}
    /\ topic = {}
    /\ dbSlots = {}
    /\ reservedOpen = {}
    /\ reservedStopped = FALSE
    /\ falseRejection = FALSE
    /\ requests = 0
    /\ stateChanges = 0
    /\ redisDataLosses = 0

Finish(s) ==
    /\ pc'        = [pc EXCEPT ![s] = "idle"]
    /\ req'       = [req EXCEPT ![s] = NoUser]
    /\ reqId'     = [reqId EXCEPT ![s] = NoRequest]
    /\ reqSlot'   = [reqSlot EXCEPT ![s] = NoSlot]
    /\ replaying' = [replaying EXCEPT ![s] = FALSE]

FreeSlots(u) == Slots \ {r.slot : r \in {x \in redisSlots : x.user = u}}
MinOf(S)     == CHOOSE x \in S : \A y \in S : x <= y

\* 서버 s 가 지금 처리 중인 발급 이벤트
Message(s) == [user |-> req[s], slot |-> reqSlot[s], id |-> reqId[s]]
MessageOf(r) == [user |-> r.user, slot |-> r.slot, id |-> r.id]

\* 서버 s 의 요청이 앞서 선점한 자리
Mine(s) == {r \in redisSlots : r.user = req[s] /\ r.id = reqId[s]}

-----------------------------------------------------------------------------
\* 시간이 흐른다. 요청을 처리하는 어느 단계 사이에서든 일어난다.
Tick ==
    /\ now < MaxTime
    /\ now' = now + 1
    /\ UNCHANGED <<stateVars, serverVars, leaseVars, redisSlots, topic, dbSlots, ghostVars, countVars>>

-----------------------------------------------------------------------------
(* coupon-consumer: 캠페인 상태 *)

ChangeState(state) ==
    /\ stateChanges < MaxStateChanges
    /\ stateChanges' = stateChanges + 1
    /\ campaignState' = state
    /\ UNCHANGED <<now, serverVars, leaseVars, redisSlots, topic, dbSlots, ghostVars,
                   requests, redisDataLosses>>

\* DB 에 저장한다. 응답은 ConfirmStop 에서 한다.
PauseCampaign ==
    /\ campaignState = "active"
    /\ ChangeState("paused")
    /\ stoppedAt' = now
    /\ stopConfirmed' = FALSE

ResumeCampaign ==
    /\ campaignState = "paused"
    /\ ChangeState("active")
    /\ stopConfirmed' = FALSE
    /\ UNCHANGED stoppedAt

\* 중지된 캠페인을 종료하면 멈춘 시각은 그대로다.
EndCampaign ==
    /\ campaignState # "ended"
    /\ ChangeState("ended")
    /\ stoppedAt' = IF campaignState = "active" THEN now ELSE stoppedAt
    /\ stopConfirmed' = IF campaignState = "active" THEN FALSE ELSE stopConfirmed

\* 중지·종료 요청에 성공으로 응답한다.
ConfirmStop ==
    /\ campaignState # "active"
    /\ ~stopConfirmed
    /\ WaitForLease => now >= stoppedAt + Lease
    /\ stopConfirmed' = TRUE
    /\ UNCHANGED <<now, campaignState, stoppedAt, serverVars, leaseVars, redisSlots, topic, dbSlots,
                   ghostVars, countVars>>

-----------------------------------------------------------------------------
(* coupon-api *)

\* 멈춘 뒤에도 요청은 도착한다. 가지고 있는 임대를 쓰거나, 먼저 새로 읽는다.
Request(s, u, id) ==
    /\ pc[s] = "idle"
    /\ requests < MaxRequests
    /\ requests' = requests + 1
    /\ \E next \in CASE StateCheck = "lease"    -> {"renew", "reserve"}
                     [] StateCheck = "readOnce" -> {"renew"}
                     [] StateCheck = "cached"   -> {"reserve"} :
          pc' = [pc EXCEPT ![s] = next]
    /\ req'   = [req EXCEPT ![s] = u]
    /\ reqId' = [reqId EXCEPT ![s] = id]
    /\ UNCHANGED <<now, stateVars, reqSlot, replaying, leaseVars, redisSlots, topic, dbSlots,
                   ghostVars, stateChanges, redisDataLosses>>

\* 상태를 읽기 전에 Redis 시각을 적어 둔다.
BeginRenew(s) ==
    /\ pc[s] = "renew"
    /\ readFrom' = [readFrom EXCEPT ![s] = now]
    /\ pc' = [pc EXCEPT ![s] = "readState"]
    /\ UNCHANGED <<now, stateVars, req, reqId, reqSlot, replaying, answer, lease, redisSlots, topic, dbSlots,
                   ghostVars, countVars>>

\* coupon-consumer 가 DB 에서 상태를 읽는다. 이 뒤로 상태가 바뀌어도 서버는 모른다.
ReadState(s) ==
    /\ pc[s] = "readState"
    /\ answer' = [answer EXCEPT ![s] = campaignState]
    /\ pc' = [pc EXCEPT ![s] = "receive"]
    /\ UNCHANGED <<now, stateVars, req, reqId, reqSlot, replaying, readFrom, lease, redisSlots, topic, dbSlots,
                   ghostVars, countVars>>

\* 응답을 받아 임대를 만든다.
ReceiveState(s) ==
    /\ pc[s] = "receive"
    /\ lease' = [lease EXCEPT ![s] =
          [state |-> answer[s],
           until |-> (IF LeaseFromReadStart THEN readFrom[s] ELSE now) + Lease]]
    /\ answer' = [answer EXCEPT ![s] = "active"]
    /\ readFrom' = [readFrom EXCEPT ![s] = 0]
    /\ pc' = [pc EXCEPT ![s] = "reserve"]
    /\ UNCHANGED <<now, stateVars, req, reqId, reqSlot, replaying, redisSlots, topic, dbSlots,
                   ghostVars, countVars>>

\* Redis Lua 스크립트: 하나의 원자 스텝. 임대의 만료 확인과 선점이 같은 시각에 일어난다.
ReserveAtomic(s) ==
    /\ pc[s] = "reserve"
    /\ LET u       == req[s]
           expired == StateCheck = "lease" /\ now >= lease[s].until
           stopped == lease[s].state # "active"
       IN
       IF Mine(s) # {} /\ (ReplayWhenStopped \/ (~expired /\ ~stopped))
         THEN LET r == CHOOSE x \in Mine(s) : TRUE IN
              /\ redisSlots' = (redisSlots \ {r}) \cup {[r EXCEPT !.replayed = TRUE]}
              /\ reqSlot' = [reqSlot EXCEPT ![s] = r.slot]
              /\ replaying' = [replaying EXCEPT ![s] = TRUE]
              /\ pc' = [pc EXCEPT ![s] = "publish"]
              /\ UNCHANGED <<req, reqId, ghostVars>>
       ELSE IF expired
         THEN /\ pc' = [pc EXCEPT ![s] = "renew"]
              /\ UNCHANGED <<req, reqId, reqSlot, replaying, redisSlots, ghostVars>>
       ELSE IF stopped
         THEN /\ falseRejection' = (falseRejection \/ Mine(s) # {})
              /\ Finish(s)
              /\ UNCHANGED <<redisSlots, reservedOpen, reservedStopped>>
       ELSE IF FreeSlots(u) = {} \/ Cardinality(redisSlots) >= Limit
         THEN /\ Finish(s)
              /\ UNCHANGED <<redisSlots, ghostVars>>
         ELSE LET slot == MinOf(FreeSlots(u)) IN
              /\ redisSlots' = redisSlots \cup
                     {[user |-> u, slot |-> slot, id |-> reqId[s], replayed |-> FALSE]}
              /\ reservedOpen' = IF stopConfirmed THEN reservedOpen
                                 ELSE reservedOpen \cup {[user |-> u, id |-> reqId[s]]}
              /\ reservedStopped' = (reservedStopped \/ stopConfirmed)
              /\ reqSlot' = [reqSlot EXCEPT ![s] = slot]
              /\ pc' = [pc EXCEPT ![s] = "publish"]
              /\ UNCHANGED <<req, reqId, replaying, falseRejection>>
    /\ UNCHANGED <<now, stateVars, leaseVars, topic, dbSlots, countVars>>

\* Kafka 발행 성공. 캠페인이 멈췄어도 발행한다.
Publish(s) ==
    /\ pc[s] = "publish"
    /\ topic' = topic \cup {Message(s)}
    /\ Finish(s)
    /\ UNCHANGED <<now, stateVars, leaseVars, redisSlots, dbSlots, ghostVars, countVars>>

\* Kafka 발행이 확실히 실패. 재사용된 적이 없는 자리만 되돌린다 (R03).
PublishFailCompensate(s) ==
    /\ pc[s] = "publish"
    /\ ~replaying[s]
    /\ redisSlots' = {r \in redisSlots : ~(MessageOf(r) = Message(s) /\ ~r.replayed)}
    /\ Finish(s)
    /\ UNCHANGED <<now, stateVars, leaseVars, topic, dbSlots, ghostVars, countVars>>

\* 처리 도중 서버가 죽거나, 상태를 읽지 못하거나, 발행을 포기한다. 선점은 남는다.
ServerCrash(s) ==
    /\ pc[s] # "idle"
    /\ Finish(s)
    /\ answer' = [answer EXCEPT ![s] = "active"]
    /\ readFrom' = [readFrom EXCEPT ![s] = 0]
    /\ UNCHANGED <<now, stateVars, lease, redisSlots, topic, dbSlots, ghostVars, countVars>>

\* 복구 작업이 남은 선점을 다시 발행한다. 캠페인이 멈췄어도 발행한다.
RepublishPending(r) ==
    /\ r \in redisSlots
    /\ redisSlots' = (redisSlots \ {r}) \cup {[r EXCEPT !.replayed = TRUE]}
    /\ topic' = topic \cup {MessageOf(r)}
    /\ UNCHANGED <<now, stateVars, serverVars, leaseVars, dbSlots, ghostVars, countVars>>

\* 장애: Redis 가 선점의 일부를 잃는다. 임대는 Redis 에 두지 않으므로 영향이 없다.
RedisDataLoss ==
    /\ redisDataLosses < MaxRedisDataLoss
    /\ \E left \in SUBSET redisSlots : redisSlots' = left
    /\ redisDataLosses' = redisDataLosses + 1
    /\ UNCHANGED <<now, stateVars, serverVars, leaseVars, topic, dbSlots, ghostVars, requests, stateChanges>>

-----------------------------------------------------------------------------
(* coupon-consumer: 발행된 이벤트를 DB 에 저장한다. 캠페인 상태는 확인하지 않는다. *)

ConsumeAndInsert(m) ==
    /\ m \in topic
    /\ ~\E d \in dbSlots : d.user = m.user /\ (d.slot = m.slot \/ d.id = m.id)
    /\ Cardinality(dbSlots) < Limit
    /\ dbSlots' = dbSlots \cup {m}
    /\ UNCHANGED <<now, stateVars, serverVars, leaseVars, redisSlots, topic, ghostVars, countVars>>

-----------------------------------------------------------------------------
Next ==
    \/ Tick
    \/ PauseCampaign
    \/ ResumeCampaign
    \/ EndCampaign
    \/ ConfirmStop
    \/ \E s \in Servers, u \in Users, id \in RequestIds : Request(s, u, id)
    \/ \E s \in Servers :
          \/ BeginRenew(s)
          \/ ReadState(s)
          \/ ReceiveState(s)
          \/ ReserveAtomic(s)
          \/ Publish(s)
          \/ PublishFailCompensate(s)
          \/ ServerCrash(s)
    \/ \E r \in redisSlots : RepublishPending(r)
    \/ RedisDataLoss
    \/ \E m \in topic : ConsumeAndInsert(m)

Spec == Init /\ [][Next]_vars

\* 이름만 다른 상태를 하나로 보는 대칭 축소.
Symmetry == Permutations(Servers) \cup Permutations(Users) \cup Permutations(RequestIds)

-----------------------------------------------------------------------------
\* ★ 핵심 성질: 중지·종료가 성공으로 응답한 뒤에는 새 자리가 선점되지 않는다.
NoReservationAfterStop == ~reservedStopped

\* ★ 핵심 성질: 발급된 쿠폰은 모두 멈췄다고 응답하기 전에 선점한 요청의 것이다.
IssuedReservedBeforeStop == \A d \in dbSlots : [user |-> d.user, id |-> d.id] \in reservedOpen

\* 자리를 쥐고 있어 쿠폰이 발급될 요청을 거절하지 않는다. (R05 와 같은 성질)
NoFalseRejection == ~falseRejection

\* 종료한 캠페인은 다시 열리지 않는다.
EndedIsFinal == [][campaignState = "ended" => campaignState' = "ended"]_vars

\* 상태 검증이 섞여도 R01 ~ R03 의 성질이 지켜진다.
NoOverIssuance     == Cardinality(dbSlots) <= Limit
RedisNoOverReserve == Cardinality(redisSlots) <= Limit
MemberLimit        == \A u \in Users : Cardinality({d \in dbSlots : d.user = u}) <= PerMemberLimit
OneIssuePerRequest ==
    \A a, b \in dbSlots : (a.user = b.user /\ a.id = b.id) => a = b

=============================================================================
