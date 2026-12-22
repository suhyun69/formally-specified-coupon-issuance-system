-------------------------- MODULE R05_Eligibility --------------------------
(***************************************************************************)
(* R05 : 발급 자격 검증 - 대상이 아닌 회원에게 발급 금지                          *)
(*                                                                         *)
(* 대상                                                                     *)
(*   - 캠페인마다 발급할 수 있는 회원 등급(EligibleGrades)을 정한다. 한도처럼      *)
(*     시작한 뒤에는 바뀌지 않으므로 상수다.                                     *)
(*   - 회원의 등급은 언제든 바뀔 수 있다. 자격은 "요청을 처리할 때"의 등급으로         *)
(*     판정하고, 그 뒤에 등급이 바뀌어도 발급을 취소하지 않는다.                    *)
(*                                                                         *)
(* 설계                                                                     *)
(*   - 새 자리는 등급을 확인한 요청만 선점한다. 토픽과 DB 에는 선점한 요청만 가므로   *)
(*     컨슈머와 복구 작업은 자격을 다시 확인하지 않아도 된다.                       *)
(*   - 대상이었던 요청이 자리를 선점한 뒤 등급이 바뀌고, 클라이언트가 같은 요청 ID 로  *)
(*     재시도할 수 있다. 그 자리의 쿠폰은 이미 발급됐거나 곧 발급되므로 "대상이 아님"   *)
(*     으로 거절하면 거짓 응답이다. 대상이 아니어도 앞서 선점한 자리는 재사용한다.      *)
(*                                                                         *)
(* 단순화                                                                    *)
(*   - topic 은 발행된 이벤트의 집합이다 (R04.5 와 같음).                         *)
(*   - 미확인 목록과 복구 작업의 단계는 R04.5 에서 검증했다. 여기서는 선점이 남아 있으면 *)
(*     언제든 다시 발행될 수 있다고 둔다 (RepublishPending).                      *)
(*                                                                         *)
(* 설계 선택 상수                                                            *)
(*   EligibilityCheck TRUE : 선점하기 전에 등급을 확인                          *)
(*                    FALSE: 확인하지 않음 (R04.5 까지의 설계)                   *)
(*   ReplayIneligible TRUE : 대상이 아니어도 앞서 선점한 자리는 재사용             *)
(*                    FALSE: 선점 기록을 보지 않고 거절 (잘못된 설계)              *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    Limit,              \* 캠페인의 총 발급 한도
    PerMemberLimit,     \* 캠페인의 회원별 한도
    Users,              \* 발급을 요청하는 사용자 집합
    RequestIds,         \* 클라이언트가 붙이는 요청 ID 집합. 회원마다 따로 센다
    Servers,            \* 동시에 요청을 처리하는 coupon-api 워커 집합
    Grades,             \* 회원 등급 집합
    EligibleGrades,     \* 캠페인이 발급 대상으로 정한 등급 집합
    NoUser,             \* "처리 중인 사용자 없음"을 나타내는 모델 값
    NoRequest,          \* "처리 중인 요청 없음"을 나타내는 모델 값
    NoGrade,            \* "회원이 아님"을 나타내는 모델 값
    MaxRequests,        \* 재시도를 포함해 도착하는 요청 수 상한 (모델 크기 제한)
    MaxGradeChanges,    \* 등급이 바뀌는 횟수 상한 (모델 크기 제한)
    MaxRedisDataLoss,   \* Redis 데이터 유실 장애가 일어나는 횟수 상한 (0 = 유실 없음)
    EligibilityCheck,   \* BOOLEAN, 위 설명 참고
    ReplayIneligible    \* BOOLEAN, 위 설명 참고

ASSUME
    /\ Limit \in Nat \ {0}
    /\ PerMemberLimit \in Nat \ {0}
    /\ Servers # {}
    /\ EligibleGrades \subseteq Grades
    /\ EligibleGrades # {}
    /\ NoUser \notin Users
    /\ NoRequest \notin RequestIds
    /\ NoGrade \notin Grades
    /\ MaxRequests \in Nat
    /\ MaxGradeChanges \in Nat
    /\ MaxRedisDataLoss \in Nat
    /\ EligibilityCheck \in BOOLEAN
    /\ ReplayIneligible \in BOOLEAN

Slots  == 1..PerMemberLimit
NoSlot == 0

PCs == {"idle",        \* 요청 대기
        "checkMember", \* member-api 에서 등급을 읽어 자격 판정
        "reserve",     \* Redis 선점 시도
        "publish"}     \* Kafka 발행

\* 발급 이벤트이자 발급 한 건
Messages == [user : Users, slot : Slots, id : RequestIds]

\* Redis 에 저장하는 선점 한 건
Reservations == [user : Users, slot : Slots, id : RequestIds, replayed : BOOLEAN]

VARIABLES
    \* member-api
    grade,          \* grade[u]    : 회원의 지금 등급. 회원이 아니면 NoGrade
    \* coupon-api
    pc,             \* pc[s]       : 서버 s 의 처리 단계
    req,            \* req[s]      : 서버 s 가 처리 중인 회원
    reqId,          \* reqId[s]    : 서버 s 가 처리 중인 요청 ID
    reqSlot,        \* reqSlot[s]  : 선점했거나 재사용한 자리
    replaying,      \* replaying[s]: 앞선 요청의 자리를 재사용했는가
    eligible,       \* eligible[s] : 자격 판정 결과
    \* Redis
    redisSlots,     \* 선점된 자리 집합 (Reservations)
    \* Kafka, DB
    topic,          \* 발행된 이벤트의 집합
    dbSlots,        \* 발급 테이블의 행 집합 (Messages)
    \* 모델 전용
    approved,       \* 처리할 때 실제로 대상 등급이었던 요청의 집합
    falseRejection, \* 자리를 쥐고 있는 요청에 "대상이 아님"이라고 답한 적이 있는가
    requests,       \* 지금까지 도착한 요청 수
    gradeChanges,   \* 지금까지 등급이 바뀐 횟수
    redisDataLosses \* 지금까지 일어난 Redis 데이터 유실 횟수

serverVars == <<pc, req, reqId, reqSlot, replaying, eligible>>
ghostVars  == <<approved, falseRejection>>
countVars  == <<requests, gradeChanges, redisDataLosses>>
vars       == <<grade, serverVars, redisSlots, topic, dbSlots, ghostVars, countVars>>

-----------------------------------------------------------------------------
TypeOK ==
    /\ grade     \in [Users -> Grades \cup {NoGrade}]
    /\ pc        \in [Servers -> PCs]
    /\ req       \in [Servers -> Users \cup {NoUser}]
    /\ reqId     \in [Servers -> RequestIds \cup {NoRequest}]
    /\ reqSlot   \in [Servers -> Slots \cup {NoSlot}]
    /\ replaying \in [Servers -> BOOLEAN]
    /\ eligible  \in [Servers -> BOOLEAN]
    /\ redisSlots \subseteq Reservations
    /\ topic \subseteq Messages
    /\ dbSlots \subseteq Messages
    /\ approved \subseteq [user : Users, id : RequestIds]
    /\ falseRejection \in BOOLEAN
    /\ requests \in 0..MaxRequests
    /\ gradeChanges \in 0..MaxGradeChanges
    /\ redisDataLosses \in 0..MaxRedisDataLoss

\* 처음 등급은 아무 값이나 될 수 있다. 회원이 아닌 사용자도 있다.
Init ==
    /\ grade \in [Users -> Grades \cup {NoGrade}]
    /\ pc        = [s \in Servers |-> "idle"]
    /\ req       = [s \in Servers |-> NoUser]
    /\ reqId     = [s \in Servers |-> NoRequest]
    /\ reqSlot   = [s \in Servers |-> NoSlot]
    /\ replaying = [s \in Servers |-> FALSE]
    /\ eligible  = [s \in Servers |-> FALSE]
    /\ redisSlots = {}
    /\ topic = {}
    /\ dbSlots = {}
    /\ approved = {}
    /\ falseRejection = FALSE
    /\ requests = 0
    /\ gradeChanges = 0
    /\ redisDataLosses = 0

Finish(s) ==
    /\ pc'        = [pc EXCEPT ![s] = "idle"]
    /\ req'       = [req EXCEPT ![s] = NoUser]
    /\ reqId'     = [reqId EXCEPT ![s] = NoRequest]
    /\ reqSlot'   = [reqSlot EXCEPT ![s] = NoSlot]
    /\ replaying' = [replaying EXCEPT ![s] = FALSE]
    /\ eligible'  = [eligible EXCEPT ![s] = FALSE]

FreeSlots(u) == Slots \ {r.slot : r \in {x \in redisSlots : x.user = u}}
MinOf(S)     == CHOOSE x \in S : \A y \in S : x <= y

\* 서버 s 가 지금 처리 중인 발급 이벤트
Message(s) == [user |-> req[s], slot |-> reqSlot[s], id |-> reqId[s]]
MessageOf(r) == [user |-> r.user, slot |-> r.slot, id |-> r.id]

\* 서버 s 의 요청이 앞서 선점한 자리
Mine(s) == {r \in redisSlots : r.user = req[s] /\ r.id = reqId[s]}

\* "대상이 아님"으로 거절한다.
RejectIneligible(s) ==
    /\ falseRejection' = (falseRejection \/ Mine(s) # {})
    /\ Finish(s)

-----------------------------------------------------------------------------
(* member-api *)

\* 회원의 등급이 바뀌거나, 회원이 아니던 사용자가 가입한다. 요청을 처리하는 도중에도 일어난다.
ChangeGrade(u, g) ==
    /\ gradeChanges < MaxGradeChanges
    /\ g # grade[u]
    /\ grade' = [grade EXCEPT ![u] = g]
    /\ gradeChanges' = gradeChanges + 1
    /\ UNCHANGED <<serverVars, redisSlots, topic, dbSlots, ghostVars, requests, redisDataLosses>>

-----------------------------------------------------------------------------
(* coupon-api *)

Request(s, u, id) ==
    /\ pc[s] = "idle"
    /\ requests < MaxRequests
    /\ requests' = requests + 1
    /\ pc'    = [pc EXCEPT ![s] = "checkMember"]
    /\ req'   = [req EXCEPT ![s] = u]
    /\ reqId' = [reqId EXCEPT ![s] = id]
    /\ UNCHANGED <<grade, reqSlot, replaying, eligible, redisSlots, topic, dbSlots,
                   ghostVars, gradeChanges, redisDataLosses>>

\* member-api 에서 읽은 지금 등급으로 자격을 판정한다. 회원이 아니면(NoGrade) 대상이 아니다.
CheckEligibility(s) ==
    /\ pc[s] = "checkMember"
    /\ LET inTarget == grade[req[s]] \in EligibleGrades IN
       /\ approved' = IF inTarget
             THEN approved \cup {[user |-> req[s], id |-> reqId[s]]} ELSE approved
       /\ IF EligibilityCheck /\ ~inTarget /\ ~ReplayIneligible
            THEN RejectIneligible(s)
            ELSE /\ eligible' = [eligible EXCEPT ![s] = inTarget \/ ~EligibilityCheck]
                 /\ pc' = [pc EXCEPT ![s] = "reserve"]
                 /\ UNCHANGED <<req, reqId, reqSlot, replaying, falseRejection>>
    /\ UNCHANGED <<grade, redisSlots, topic, dbSlots, countVars>>

\* Redis Lua 스크립트: 하나의 원자 스텝. 새 자리는 자격이 있는 요청만 선점한다.
ReserveAtomic(s) ==
    /\ pc[s] = "reserve"
    /\ LET u == req[s] IN
       IF Mine(s) # {}
         THEN LET r == CHOOSE x \in Mine(s) : TRUE IN
              /\ redisSlots' = (redisSlots \ {r}) \cup {[r EXCEPT !.replayed = TRUE]}
              /\ reqSlot' = [reqSlot EXCEPT ![s] = r.slot]
              /\ replaying' = [replaying EXCEPT ![s] = TRUE]
              /\ pc' = [pc EXCEPT ![s] = "publish"]
              /\ UNCHANGED <<req, reqId, eligible, falseRejection>>
       ELSE IF ~eligible[s]
         THEN /\ RejectIneligible(s)
              /\ UNCHANGED redisSlots
       ELSE IF FreeSlots(u) = {} \/ Cardinality(redisSlots) >= Limit
         THEN /\ Finish(s)
              /\ UNCHANGED <<redisSlots, falseRejection>>
         ELSE LET slot == MinOf(FreeSlots(u)) IN
              /\ redisSlots' = redisSlots \cup
                     {[user |-> u, slot |-> slot, id |-> reqId[s], replayed |-> FALSE]}
              /\ reqSlot' = [reqSlot EXCEPT ![s] = slot]
              /\ pc' = [pc EXCEPT ![s] = "publish"]
              /\ UNCHANGED <<req, reqId, replaying, eligible, falseRejection>>
    /\ UNCHANGED <<grade, topic, dbSlots, approved, countVars>>

\* Kafka 발행 성공.
Publish(s) ==
    /\ pc[s] = "publish"
    /\ topic' = topic \cup {Message(s)}
    /\ Finish(s)
    /\ UNCHANGED <<grade, redisSlots, dbSlots, ghostVars, countVars>>

\* Kafka 발행이 확실히 실패. 재사용된 적이 없는 자리만 되돌린다 (R03).
PublishFailCompensate(s) ==
    /\ pc[s] = "publish"
    /\ ~replaying[s]
    /\ redisSlots' = {r \in redisSlots : ~(MessageOf(r) = Message(s) /\ ~r.replayed)}
    /\ Finish(s)
    /\ UNCHANGED <<grade, topic, dbSlots, ghostVars, countVars>>

\* 처리 도중 서버가 죽거나 발행을 포기한다. 선점은 남는다.
ServerCrash(s) ==
    /\ pc[s] # "idle"
    /\ Finish(s)
    /\ UNCHANGED <<grade, redisSlots, topic, dbSlots, ghostVars, countVars>>

\* 복구 작업이 남은 선점을 다시 발행한다. 그 사이 등급이 바뀌었어도 자격을 다시 묻지 않는다.
RepublishPending(r) ==
    /\ r \in redisSlots
    /\ redisSlots' = (redisSlots \ {r}) \cup {[r EXCEPT !.replayed = TRUE]}
    /\ topic' = topic \cup {MessageOf(r)}
    /\ UNCHANGED <<grade, serverVars, dbSlots, ghostVars, countVars>>

\* 장애: Redis 가 선점의 일부를 잃는다.
RedisDataLoss ==
    /\ redisDataLosses < MaxRedisDataLoss
    /\ \E left \in SUBSET redisSlots : redisSlots' = left
    /\ redisDataLosses' = redisDataLosses + 1
    /\ UNCHANGED <<grade, serverVars, topic, dbSlots, ghostVars, requests, gradeChanges>>

-----------------------------------------------------------------------------
(* coupon-consumer: 발행된 이벤트를 DB 에 저장한다. 중복과 한도 초과는 거절한다. *)

ConsumeAndInsert(m) ==
    /\ m \in topic
    /\ ~\E d \in dbSlots : d.user = m.user /\ (d.slot = m.slot \/ d.id = m.id)
    /\ Cardinality(dbSlots) < Limit
    /\ dbSlots' = dbSlots \cup {m}
    /\ UNCHANGED <<grade, serverVars, redisSlots, topic, ghostVars, countVars>>

-----------------------------------------------------------------------------
Next ==
    \/ \E u \in Users, g \in Grades : ChangeGrade(u, g)
    \/ \E s \in Servers, u \in Users, id \in RequestIds : Request(s, u, id)
    \/ \E s \in Servers :
          \/ CheckEligibility(s)
          \/ ReserveAtomic(s)
          \/ Publish(s)
          \/ PublishFailCompensate(s)
          \/ ServerCrash(s)
    \/ \E r \in redisSlots : RepublishPending(r)
    \/ RedisDataLoss
    \/ \E m \in topic : ConsumeAndInsert(m)

Spec == Init /\ [][Next]_vars

\* 이름만 다른 상태를 하나로 보는 대칭 축소. 등급은 대상 여부가 다르므로 넣지 않는다.
Symmetry == Permutations(Servers) \cup Permutations(Users) \cup Permutations(RequestIds)

-----------------------------------------------------------------------------
Approved(m) == [user |-> m.user, id |-> m.id] \in approved

\* ★ 핵심 성질: 쿠폰은 요청을 처리할 때 대상 등급이었던 회원의 요청에만 발급된다.
OnlyEligibleIssued == \A d \in dbSlots : Approved(d)

\* 대상이 아닌 회원은 자리도 차지하지 않는다. 대상 회원이 받을 수량이 줄지 않는다.
OnlyEligibleReserved == \A r \in redisSlots : Approved(r)

\* ★ 핵심 성질: 자리를 쥐고 있어 쿠폰이 발급될 요청에 "대상이 아님"이라고 답하지 않는다.
NoFalseRejection == ~falseRejection

\* 자격 검증이 섞여도 R01 ~ R03 의 성질이 지켜진다.
NoOverIssuance     == Cardinality(dbSlots) <= Limit
RedisNoOverReserve == Cardinality(redisSlots) <= Limit
MemberLimit        == \A u \in Users : Cardinality({d \in dbSlots : d.user = u}) <= PerMemberLimit
OneIssuePerRequest ==
    \A a, b \in dbSlots : (a.user = b.user /\ a.id = b.id) => a = b

=============================================================================
