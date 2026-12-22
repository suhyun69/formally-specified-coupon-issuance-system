-------------------------- MODULE R06_IssuePeriod --------------------------
(***************************************************************************)
(* R06 : 기간 검증 - 발급 기간 외 신규 발급 금지                                *)
(*                                                                         *)
(* 기간                                                                     *)
(*   - 캠페인마다 발급 기간 [OpensAt, ClosesAt) 을 정한다. 종료 시각은 포함하지    *)
(*     않는다. 한도처럼 시작한 뒤에는 바뀌지 않으므로 상수다.                      *)
(*   - "신규 발급"은 새 자리를 선점하는 것이다. 기간 안에 선점한 요청은 발행, 재시도,   *)
(*     복구, DB 저장이 종료 시각을 넘겨도 끝까지 발급한다.                         *)
(*                                                                         *)
(* 설계                                                                     *)
(*   - 시각은 Redis 시계 하나로 재고, 선점과 같은 원자 스텝에서 확인한다. 서버가 먼저   *)
(*     확인하고 나서 선점하면, 그 사이 종료 시각이 지나 기간 밖에서 선점할 수 있다.      *)
(*   - 기간 밖이어도 같은 요청 ID 로 앞서 선점한 자리는 재사용한다. 그 쿠폰은 이미       *)
(*     발급됐거나 곧 발급되므로 "종료됨"으로 거절하면 거짓 응답이다 (R05 와 같은 규칙).   *)
(*                                                                         *)
(* 단순화                                                                    *)
(*   - topic 과 RepublishPending 은 R05 와 같다. 회원 자격은 R05 에서 검증했다.    *)
(*   - now 는 Redis 시계다. 뒤로 가지 않는다고 둔다.                             *)
(*                                                                         *)
(* 설계 선택 상수                                                            *)
(*   PeriodCheck "atReserve"     : 선점하는 원자 스텝에서 확인                  *)
(*               "beforeReserve" : 선점하기 전에 따로 확인 (잘못된 설계)           *)
(*               "none"          : 확인하지 않음 (R05 까지의 설계)               *)
(*   ReplayOutsidePeriod TRUE : 기간 밖이어도 앞서 선점한 자리는 재사용            *)
(*                       FALSE: 선점 기록을 보지 않고 거절 (잘못된 설계)           *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    Limit,              \* 캠페인의 총 발급 한도
    PerMemberLimit,     \* 캠페인의 회원별 한도
    Users,              \* 발급을 요청하는 회원 집합
    RequestIds,         \* 클라이언트가 붙이는 요청 ID 집합. 회원마다 따로 센다
    Servers,            \* 동시에 요청을 처리하는 coupon-api 워커 집합
    OpensAt,            \* 발급을 시작하는 시각 (포함)
    ClosesAt,           \* 발급을 마치는 시각 (포함하지 않음)
    NoUser,             \* "처리 중인 사용자 없음"을 나타내는 모델 값
    NoRequest,          \* "처리 중인 요청 없음"을 나타내는 모델 값
    MaxTime,            \* 모델이 다루는 마지막 시각 (모델 크기 제한)
    MaxRequests,        \* 재시도를 포함해 도착하는 요청 수 상한 (모델 크기 제한)
    MaxRedisDataLoss,   \* Redis 데이터 유실 장애가 일어나는 횟수 상한 (0 = 유실 없음)
    PeriodCheck,        \* 위 설명 참고
    ReplayOutsidePeriod \* BOOLEAN, 위 설명 참고

ASSUME
    /\ Limit \in Nat \ {0}
    /\ PerMemberLimit \in Nat \ {0}
    /\ Servers # {}
    /\ OpensAt \in Nat
    /\ ClosesAt \in Nat
    /\ OpensAt < ClosesAt
    /\ NoUser \notin Users
    /\ NoRequest \notin RequestIds
    /\ MaxTime \in Nat
    /\ MaxRequests \in Nat
    /\ MaxRedisDataLoss \in Nat
    /\ PeriodCheck \in {"atReserve", "beforeReserve", "none"}
    /\ ReplayOutsidePeriod \in BOOLEAN

Slots  == 1..PerMemberLimit
NoSlot == 0

PCs == {"idle",        \* 요청 대기
        "checkPeriod", \* 선점하기 전에 따로 기간 확인. 잘못된 설계 전용
        "reserve",     \* Redis 선점 시도
        "publish"}     \* Kafka 발행

\* 발급 이벤트이자 발급 한 건
Messages == [user : Users, slot : Slots, id : RequestIds]

\* Redis 에 저장하는 선점 한 건
Reservations == [user : Users, slot : Slots, id : RequestIds, replayed : BOOLEAN]

VARIABLES
    now,            \* Redis 시계의 지금 시각
    \* coupon-api
    pc,             \* pc[s]       : 서버 s 의 처리 단계
    req,            \* req[s]      : 서버 s 가 처리 중인 회원
    reqId,          \* reqId[s]    : 서버 s 가 처리 중인 요청 ID
    reqSlot,        \* reqSlot[s]  : 선점했거나 재사용한 자리
    replaying,      \* replaying[s]: 앞선 요청의 자리를 재사용했는가
    \* Redis
    redisSlots,     \* 선점된 자리 집합 (Reservations)
    \* Kafka, DB
    topic,          \* 발행된 이벤트의 집합
    dbSlots,        \* 발급 테이블의 행 집합 (Messages)
    \* 모델 전용
    reservedAt,     \* 새 자리를 선점한 요청과 그 시각의 기록
    falseRejection, \* 자리를 쥐고 있는 요청을 거절한 적이 있는가
    requests,       \* 지금까지 도착한 요청 수
    redisDataLosses \* 지금까지 일어난 Redis 데이터 유실 횟수

serverVars == <<pc, req, reqId, reqSlot, replaying>>
ghostVars  == <<reservedAt, falseRejection>>
countVars  == <<requests, redisDataLosses>>
vars       == <<now, serverVars, redisSlots, topic, dbSlots, ghostVars, countVars>>

-----------------------------------------------------------------------------
InPeriod(t) == OpensAt <= t /\ t < ClosesAt

TypeOK ==
    /\ now       \in 0..MaxTime
    /\ pc        \in [Servers -> PCs]
    /\ req       \in [Servers -> Users \cup {NoUser}]
    /\ reqId     \in [Servers -> RequestIds \cup {NoRequest}]
    /\ reqSlot   \in [Servers -> Slots \cup {NoSlot}]
    /\ replaying \in [Servers -> BOOLEAN]
    /\ redisSlots \subseteq Reservations
    /\ topic \subseteq Messages
    /\ dbSlots \subseteq Messages
    /\ reservedAt \subseteq [user : Users, id : RequestIds, at : 0..MaxTime]
    /\ falseRejection \in BOOLEAN
    /\ requests \in 0..MaxRequests
    /\ redisDataLosses \in 0..MaxRedisDataLoss

Init ==
    /\ now = 0
    /\ pc        = [s \in Servers |-> "idle"]
    /\ req       = [s \in Servers |-> NoUser]
    /\ reqId     = [s \in Servers |-> NoRequest]
    /\ reqSlot   = [s \in Servers |-> NoSlot]
    /\ replaying = [s \in Servers |-> FALSE]
    /\ redisSlots = {}
    /\ topic = {}
    /\ dbSlots = {}
    /\ reservedAt = {}
    /\ falseRejection = FALSE
    /\ requests = 0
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

\* "발급 기간이 아님"으로 거절한다.
RejectOutsidePeriod(s) ==
    /\ falseRejection' = (falseRejection \/ Mine(s) # {})
    /\ Finish(s)

-----------------------------------------------------------------------------
\* 시간이 흐른다. 요청을 처리하는 어느 단계 사이에서든 일어난다.
Tick ==
    /\ now < MaxTime
    /\ now' = now + 1
    /\ UNCHANGED <<serverVars, redisSlots, topic, dbSlots, ghostVars, countVars>>

-----------------------------------------------------------------------------
(* coupon-api *)

\* 기간 밖에도 요청은 도착한다.
Request(s, u, id) ==
    /\ pc[s] = "idle"
    /\ requests < MaxRequests
    /\ requests' = requests + 1
    /\ pc'    = [pc EXCEPT ![s] = IF PeriodCheck = "beforeReserve" THEN "checkPeriod" ELSE "reserve"]
    /\ req'   = [req EXCEPT ![s] = u]
    /\ reqId' = [reqId EXCEPT ![s] = id]
    /\ UNCHANGED <<now, reqSlot, replaying, redisSlots, topic, dbSlots, ghostVars, redisDataLosses>>

\* 잘못된 설계: 선점과 다른 스텝에서 기간을 확인한다.
CheckPeriodEarly(s) ==
    /\ pc[s] = "checkPeriod"
    /\ IF InPeriod(now)
         THEN /\ pc' = [pc EXCEPT ![s] = "reserve"]
              /\ UNCHANGED <<req, reqId, reqSlot, replaying, falseRejection>>
         ELSE RejectOutsidePeriod(s)
    /\ UNCHANGED <<now, redisSlots, topic, dbSlots, reservedAt, countVars>>

\* Redis Lua 스크립트: 하나의 원자 스텝. 기간 확인과 선점이 같은 시각에 일어난다.
ReserveAtomic(s) ==
    /\ pc[s] = "reserve"
    /\ LET u == req[s]
           closed == PeriodCheck = "atReserve" /\ ~InPeriod(now)
       IN
       IF Mine(s) # {} /\ (ReplayOutsidePeriod \/ ~closed)
         THEN LET r == CHOOSE x \in Mine(s) : TRUE IN
              /\ redisSlots' = (redisSlots \ {r}) \cup {[r EXCEPT !.replayed = TRUE]}
              /\ reqSlot' = [reqSlot EXCEPT ![s] = r.slot]
              /\ replaying' = [replaying EXCEPT ![s] = TRUE]
              /\ pc' = [pc EXCEPT ![s] = "publish"]
              /\ UNCHANGED <<req, reqId, ghostVars>>
       ELSE IF closed
         THEN /\ RejectOutsidePeriod(s)
              /\ UNCHANGED <<redisSlots, reservedAt>>
       ELSE IF FreeSlots(u) = {} \/ Cardinality(redisSlots) >= Limit
         THEN /\ Finish(s)
              /\ UNCHANGED <<redisSlots, ghostVars>>
         ELSE LET slot == MinOf(FreeSlots(u)) IN
              /\ redisSlots' = redisSlots \cup
                     {[user |-> u, slot |-> slot, id |-> reqId[s], replayed |-> FALSE]}
              /\ reservedAt' = reservedAt \cup {[user |-> u, id |-> reqId[s], at |-> now]}
              /\ reqSlot' = [reqSlot EXCEPT ![s] = slot]
              /\ pc' = [pc EXCEPT ![s] = "publish"]
              /\ UNCHANGED <<req, reqId, replaying, falseRejection>>
    /\ UNCHANGED <<now, topic, dbSlots, countVars>>

\* Kafka 발행 성공. 종료 시각이 지났어도 발행한다.
Publish(s) ==
    /\ pc[s] = "publish"
    /\ topic' = topic \cup {Message(s)}
    /\ Finish(s)
    /\ UNCHANGED <<now, redisSlots, dbSlots, ghostVars, countVars>>

\* Kafka 발행이 확실히 실패. 재사용된 적이 없는 자리만 되돌린다 (R03).
PublishFailCompensate(s) ==
    /\ pc[s] = "publish"
    /\ ~replaying[s]
    /\ redisSlots' = {r \in redisSlots : ~(MessageOf(r) = Message(s) /\ ~r.replayed)}
    /\ Finish(s)
    /\ UNCHANGED <<now, topic, dbSlots, ghostVars, countVars>>

\* 처리 도중 서버가 죽거나 발행을 포기한다. 선점은 남는다.
ServerCrash(s) ==
    /\ pc[s] # "idle"
    /\ Finish(s)
    /\ UNCHANGED <<now, redisSlots, topic, dbSlots, ghostVars, countVars>>

\* 복구 작업이 남은 선점을 다시 발행한다. 종료 시각이 지났어도 발행한다.
RepublishPending(r) ==
    /\ r \in redisSlots
    /\ redisSlots' = (redisSlots \ {r}) \cup {[r EXCEPT !.replayed = TRUE]}
    /\ topic' = topic \cup {MessageOf(r)}
    /\ UNCHANGED <<now, serverVars, dbSlots, ghostVars, countVars>>

\* 장애: Redis 가 선점의 일부를 잃는다.
RedisDataLoss ==
    /\ redisDataLosses < MaxRedisDataLoss
    /\ \E left \in SUBSET redisSlots : redisSlots' = left
    /\ redisDataLosses' = redisDataLosses + 1
    /\ UNCHANGED <<now, serverVars, topic, dbSlots, ghostVars, requests>>

-----------------------------------------------------------------------------
(* coupon-consumer: 발행된 이벤트를 DB 에 저장한다. 중복과 한도 초과는 거절한다. *)

ConsumeAndInsert(m) ==
    /\ m \in topic
    /\ ~\E d \in dbSlots : d.user = m.user /\ (d.slot = m.slot \/ d.id = m.id)
    /\ Cardinality(dbSlots) < Limit
    /\ dbSlots' = dbSlots \cup {m}
    /\ UNCHANGED <<now, serverVars, redisSlots, topic, ghostVars, countVars>>

-----------------------------------------------------------------------------
Next ==
    \/ Tick
    \/ \E s \in Servers, u \in Users, id \in RequestIds : Request(s, u, id)
    \/ \E s \in Servers :
          \/ CheckPeriodEarly(s)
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
\* ★ 핵심 성질: 새 자리는 발급 기간 안에서만 선점된다.
NewReservationInPeriod == \A r \in reservedAt : InPeriod(r.at)

\* ★ 핵심 성질: 발급된 쿠폰은 모두 발급 기간 안에 선점한 요청의 것이다.
IssuedReservedInPeriod ==
    \A d \in dbSlots : \E r \in reservedAt : r.user = d.user /\ r.id = d.id /\ InPeriod(r.at)

\* 자리를 쥐고 있어 쿠폰이 발급될 요청을 거절하지 않는다. (R05 와 같은 성질)
NoFalseRejection == ~falseRejection

\* 기간 검증이 섞여도 R01 ~ R03 의 성질이 지켜진다.
NoOverIssuance     == Cardinality(dbSlots) <= Limit
RedisNoOverReserve == Cardinality(redisSlots) <= Limit
MemberLimit        == \A u \in Users : Cardinality({d \in dbSlots : d.user = u}) <= PerMemberLimit
OneIssuePerRequest ==
    \A a, b \in dbSlots : (a.user = b.user /\ a.id = b.id) => a = b

=============================================================================
