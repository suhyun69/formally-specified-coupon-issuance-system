---------------------- MODULE R09_DuplicateConsumption ----------------------
(***************************************************************************)
(* R09 : 메시지 중복 처리 - Kafka 이벤트 중복 소비에도 중복 발급 방지               *)
(*                                                                         *)
(* 같은 발급이 여러 번 소비되는 경우                                            *)
(*   - 같은 이벤트가 토픽에 여러 번 들어감 (재시도와 복구 작업의 재발행)              *)
(*   - 처리한 뒤 오프셋을 커밋하기 전에 컨슈머가 죽어 다시 전달됨                     *)
(*   - 리밸런스 중에 두 컨슈머가 같은 메시지를 동시에 처리함                         *)
(*   - 오프셋이 과거로 되돌아가 이미 처리한 메시지를 모두 다시 소비함                  *)
(*                                                                         *)
(* 설계                                                                     *)
(*   - 중복은 DB 의 유니크 제약으로 거른다. 확인과 저장이 한 스텝이고, 모든 컨슈머가    *)
(*     같은 기록을 보며, 컨슈머가 죽어도 남는다.                                 *)
(*   - 메시지(오프셋)가 아니라 요청 (회원, 요청 ID) 으로 중복을 판단한다.             *)
(*   - 자리만 같고 요청이 다르면 중복이 아니다. Redis 가 자리를 잃어 생긴 충돌이므로     *)
(*     회원의 빈 자리에 넣는다. 빈 자리가 없을 때만 회원별 한도로 거절한다.            *)
(*   - 오프셋은 처리한 뒤에 커밋한다.                                           *)
(*                                                                         *)
(* 단순화                                                                    *)
(*   - 파티션 하나만 다룬다. 같은 회원의 이벤트는 늘 같은 파티션으로 간다.             *)
(*   - 빈 자리를 고르고 넣는 것을 한 스텝으로 둔다. 구현에서는 그 사이 다른 컨슈머가 자리를  *)
(*     차지하면 유니크 제약이 막고 다시 고르므로 결과가 같다.                       *)
(*   - 쿠폰 생성과 수량 차감이 한 스텝인 것은 R04, 재전달 소진(DLT)도 R04 에서 다룬다.  *)
(*                                                                         *)
(* 설계 선택 상수                                                            *)
(*   Dedup "constraint"      : 유니크 제약                                   *)
(*         "checkThenInsert" : 먼저 조회하고 나서 저장 (잘못된 설계)               *)
(*         "memory"          : 컨슈머가 처리한 요청을 메모리에 기억 (잘못된 설계)     *)
(*         "offset"          : 처리한 오프셋을 DB 에 기록 (잘못된 설계)            *)
(*   DuplicateBy "request"       : 같은 요청만 중복으로 봄                     *)
(*               "slotOrRequest" : 자리만 같아도 중복으로 봄 (R08 까지의 구현)     *)
(*   SlotConflict "reassign" : 자리가 겹치면 빈 자리에 넣음                    *)
(*                "reject"   : 자리가 겹치면 거절 (잘못된 설계)                 *)
(*   CommitAfterProcess TRUE  : 처리한 뒤 오프셋 커밋                          *)
(*                      FALSE : 받자마자 커밋 (잘못된 설계)                     *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, Sequences, TLC

CONSTANTS
    Limit,              \* 캠페인의 총 발급 한도
    PerMemberLimit,     \* 캠페인의 회원별 한도
    Users,              \* 발급을 요청한 회원 집합
    RequestIds,         \* 클라이언트가 붙이는 요청 ID 집합. 회원마다 따로 센다
    Consumers,          \* 메시지를 처리하는 컨슈머 집합
    MaxMessages,        \* 토픽에 들어오는 메시지 수 상한 (모델 크기 제한)
    MaxRewinds,         \* 오프셋이 되돌아가는 횟수 상한 (모델 크기 제한)
    Dedup,              \* 위 설명 참고
    DuplicateBy,        \* 위 설명 참고
    SlotConflict,       \* 위 설명 참고
    CommitAfterProcess  \* BOOLEAN, 위 설명 참고

ASSUME
    /\ Limit \in Nat \ {0}
    /\ PerMemberLimit \in Nat \ {0}
    /\ Consumers # {}
    /\ MaxMessages \in Nat
    /\ MaxRewinds \in Nat
    /\ Dedup \in {"constraint", "checkThenInsert", "memory", "offset"}
    /\ DuplicateBy \in {"request", "slotOrRequest"}
    /\ SlotConflict \in {"reassign", "reject"}
    /\ CommitAfterProcess \in BOOLEAN

Slots == 1..PerMemberLimit

\* 발급 이벤트. 정상이면 요청마다 자리가 하나지만, Redis 가 기록을 잃으면 같은 요청이 다른 자리로,
\* 다른 요청이 같은 자리로도 들어온다. 모든 조합을 허용한다.
Messages == [user : Users, slot : Slots, id : RequestIds]

WorkerPCs == {"idle",   \* 메시지 대기
              "check",  \* 저장하기 전에 따로 중복 조회. 잘못된 설계 전용
              "insert", \* DB 에 저장
              "ack"}    \* 오프셋을 커밋할 차례

VARIABLES
    \* Kafka
    topic,       \* 토픽에 들어온 메시지. 같은 이벤트가 여러 번 있을 수 있다
    offset,      \* 커밋된 오프셋. topic[1..offset] 은 처리가 끝난 것으로 본다
    \* 컨슈머
    workerPc,    \* workerPc[c]  : 컨슈머 c 의 처리 단계
    workerPos,   \* workerPos[c] : 처리 중인 메시지의 위치. 없으면 0
    memory,      \* memory[c]    : 이 컨슈머가 처리한 요청 (Dedup = "memory" 전용)
    \* DB
    dbRows,      \* dbRows[m]    : (회원, 자리, 요청 ID) 가 m 인 쿠폰 행 수. 중복 발급을 셀 수 있도록 집합이 아니라 수로 둔다
    dbCount,     \* 차감된 수량 (campaign.issued)
    seenOffsets, \* 처리했다고 기록한 오프셋 (Dedup = "offset" 전용)
    \* 모델 전용
    duplicates,  \* 중복으로 보고 버린 이벤트의 집합
    rejected,    \* 한도로 거절했다고 남긴 이벤트의 집합
    rewinds      \* 지금까지 오프셋이 되돌아간 횟수

workerVars == <<workerPc, workerPos, memory>>
dbVars     == <<dbRows, dbCount, seenOffsets>>
ghostVars  == <<duplicates, rejected>>
vars       == <<topic, offset, workerVars, dbVars, ghostVars, rewinds>>

-----------------------------------------------------------------------------
Issued(m)        == dbRows[m] > 0
RequestIssued(m) == \E d \in Messages : Issued(d) /\ d.user = m.user /\ d.id = m.id
SlotTaken(m)     == \E d \in Messages : Issued(d) /\ d.user = m.user /\ d.slot = m.slot
FreeSlots(u)     == {k \in Slots : ~\E d \in Messages : Issued(d) /\ d.user = u /\ d.slot = k}
MinOf(S)         == CHOOSE x \in S : \A y \in S : x <= y

RECURSIVE SumRows(_)
SumRows(S) == IF S = {} THEN 0
              ELSE LET m == CHOOSE x \in S : TRUE IN dbRows[m] + SumRows(S \ {m})

TypeOK ==
    /\ topic \in Seq(Messages) /\ Len(topic) <= MaxMessages
    /\ offset \in 0..Len(topic)
    /\ workerPc  \in [Consumers -> WorkerPCs]
    /\ workerPos \in [Consumers -> 0..MaxMessages]
    /\ memory    \in [Consumers -> SUBSET (Users \X RequestIds)]
    /\ dbRows    \in [Messages -> Nat]
    /\ dbCount \in Nat
    /\ seenOffsets \subseteq 1..MaxMessages
    /\ duplicates \subseteq Messages
    /\ rejected \subseteq Messages
    /\ rewinds \in 0..MaxRewinds

Init ==
    /\ topic = <<>>
    /\ offset = 0
    /\ workerPc  = [c \in Consumers |-> "idle"]
    /\ workerPos = [c \in Consumers |-> 0]
    /\ memory    = [c \in Consumers |-> {}]
    /\ dbRows    = [m \in Messages |-> 0]
    /\ dbCount = 0
    /\ seenOffsets = {}
    /\ duplicates = {}
    /\ rejected = {}
    /\ rewinds = 0

Current(c) == topic[workerPos[c]]

Release(c) ==
    /\ workerPc'  = [workerPc EXCEPT ![c] = "idle"]
    /\ workerPos' = [workerPos EXCEPT ![c] = 0]

-----------------------------------------------------------------------------
\* coupon-api 가 이벤트를 발행한다. 이미 발행한 이벤트일 수도 있다.
Publish(u, k, id) ==
    /\ Len(topic) < MaxMessages
    /\ topic' = Append(topic, [user |-> u, slot |-> k, id |-> id])
    /\ UNCHANGED <<offset, workerVars, dbVars, ghostVars, rewinds>>

-----------------------------------------------------------------------------
(* coupon-consumer *)

\* 커밋된 오프셋의 다음 메시지를 받는다. 리밸런스 중에는 앞선 컨슈머가 아직 처리하고 있을 수 있다.
ReceiveMessage(c) ==
    /\ workerPc[c] = "idle"
    /\ offset < Len(topic)
    /\ workerPos' = [workerPos EXCEPT ![c] = offset + 1]
    /\ workerPc' = [workerPc EXCEPT ![c] = IF Dedup = "checkThenInsert" THEN "check" ELSE "insert"]
    /\ offset' = IF CommitAfterProcess THEN offset ELSE offset + 1
    /\ UNCHANGED <<topic, memory, dbVars, ghostVars, rewinds>>

\* 잘못된 설계: 저장과 다른 스텝에서 중복을 조회한다.
CheckDuplicateEarly(c) ==
    /\ workerPc[c] = "check"
    /\ workerPc' = [workerPc EXCEPT ![c] = IF RequestIssued(Current(c)) THEN "ack" ELSE "insert"]
    /\ UNCHANGED <<topic, offset, workerPos, memory, dbVars, ghostVars, rewinds>>

\* 쿠폰을 저장하고 수량을 차감한다. 중복 판정도 같은 스텝이다 (유니크 제약).
ConsumeAndInsert(c) ==
    /\ workerPc[c] = "insert"
    /\ LET m == Current(c)
           sameRequest == CASE Dedup = "constraint"      -> RequestIssued(m)
                            [] Dedup = "checkThenInsert" -> FALSE
                            [] Dedup = "memory"          -> <<m.user, m.id>> \in memory[c]
                            [] Dedup = "offset"          -> workerPos[c] \in seenOffsets
           sameSlot == Dedup = "constraint" /\ SlotTaken(m)
           duplicate == sameRequest \/ (DuplicateBy = "slotOrRequest" /\ sameSlot)
           noSlot == sameSlot /\ (SlotConflict = "reject" \/ FreeSlots(m.user) = {})
           row == IF sameSlot THEN [m EXCEPT !.slot = MinOf(FreeSlots(m.user))] ELSE m
       IN
       IF duplicate
         THEN /\ duplicates' = duplicates \cup {m}
              /\ UNCHANGED <<dbRows, dbCount, rejected>>
       ELSE IF noSlot \/ dbCount >= Limit
         THEN /\ rejected' = rejected \cup {m}
              /\ UNCHANGED <<dbRows, dbCount, duplicates>>
         ELSE /\ dbRows' = [dbRows EXCEPT ![row] = @ + 1]
              /\ dbCount' = dbCount + 1
              /\ UNCHANGED ghostVars
    /\ memory' = IF Dedup = "memory"
                   THEN [memory EXCEPT ![c] = @ \cup {<<Current(c).user, Current(c).id>>}] ELSE memory
    /\ seenOffsets' = IF Dedup = "offset" THEN seenOffsets \cup {workerPos[c]} ELSE seenOffsets
    /\ workerPc' = [workerPc EXCEPT ![c] = "ack"]
    /\ UNCHANGED <<topic, offset, workerPos, rewinds>>

\* 오프셋 커밋. 그 사이 오프셋이 바뀌었으면(다른 컨슈머가 이어받음) Kafka 가 커밋을 받지 않는다.
CommitOffset(c) ==
    /\ workerPc[c] = "ack"
    /\ offset' = IF offset + 1 = workerPos[c] THEN workerPos[c] ELSE offset
    /\ Release(c)
    /\ UNCHANGED <<topic, memory, dbVars, ghostVars, rewinds>>

\* 장애: 컨슈머가 어느 단계에서든 죽는다. 메모리는 사라지고, 커밋하지 않은 메시지는 다시 전달된다.
ConsumerCrash(c) ==
    /\ workerPc[c] # "idle"
    /\ Release(c)
    /\ memory' = [memory EXCEPT ![c] = {}]
    /\ UNCHANGED <<topic, offset, dbVars, ghostVars, rewinds>>

\* 장애 또는 운영 작업: 오프셋이 과거로 되돌아간다 (오프셋 유실, 되감기).
RewindOffset ==
    /\ rewinds < MaxRewinds
    /\ \E o \in 0..offset : o # offset /\ offset' = o
    /\ rewinds' = rewinds + 1
    /\ UNCHANGED <<topic, workerVars, dbVars, ghostVars>>

-----------------------------------------------------------------------------
Next ==
    \/ \E u \in Users, k \in 1..PerMemberLimit, id \in RequestIds : Publish(u, k, id)
    \/ \E c \in Consumers :
          \/ ReceiveMessage(c)
          \/ CheckDuplicateEarly(c)
          \/ ConsumeAndInsert(c)
          \/ CommitOffset(c)
          \/ ConsumerCrash(c)
    \/ RewindOffset

Spec == Init /\ [][Next]_vars

\* 이름만 다른 상태를 하나로 보는 대칭 축소.
Symmetry == Permutations(Consumers) \cup Permutations(Users) \cup Permutations(RequestIds)

-----------------------------------------------------------------------------
\* ★ 핵심 성질: 몇 번을 소비해도 요청 하나에 쿠폰은 한 장이다.
OneIssuePerRequest ==
    \A u \in Users, id \in RequestIds : SumRows({m \in Messages : m.user = u /\ m.id = id}) <= 1

\* ★ 핵심 성질: 중복 소비가 수량을 두 번 차감하지 않는다.
QuantityMatchesCoupons == dbCount = SumRows(Messages)

\* 자리 하나에 쿠폰은 한 장이다. 자리가 PerMemberLimit 개이므로 회원별 한도도 지켜진다.
NoDuplicateSlot ==
    \A u \in Users, k \in Slots : SumRows({m \in Messages : m.user = u /\ m.slot = k}) <= 1

NoOverIssuance == SumRows(Messages) <= Limit

\* 중복으로 보고 버렸다면 그 요청의 쿠폰은 실제로 있다. 발급되지 않은 요청을 중복으로 처리하지 않는다.
DuplicateMeansIssued == \A m \in duplicates : RequestIssued(m)

\* ★ 핵심 성질: 회원별 한도나 총 한도에 닿았을 때만 거절한다. 자리가 겹쳤다는 이유로 거절하지 않는다.
\* 같은 이벤트가 거절된 뒤 다시 처리돼 발급됐을 수는 있다.
RejectedOnlyAtLimit ==
    \A m \in rejected : RequestIssued(m) \/ FreeSlots(m.user) = {} \/ dbCount >= Limit

\* 처리가 끝난 메시지는 쿠폰이 있거나, 거절된 기록이 있다. 조용히 사라지는 메시지는 없다.
EveryMessageHandled ==
    \A i \in 1..offset : RequestIssued(topic[i]) \/ topic[i] \in rejected

\* 발급된 쿠폰은 중복 소비로 바뀌거나 지워지지 않는다.
IssuedMonotonic == [][\A m \in Messages : dbRows'[m] >= dbRows[m]]_vars

=============================================================================
