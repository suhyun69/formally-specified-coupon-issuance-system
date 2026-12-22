------------------------ MODULE R10_EventConsistency ------------------------
(***************************************************************************)
(* R10 : 이벤트 발행 정합성 - 실제 발급 내역과 발급 이벤트의 일치                   *)
(*                                                                         *)
(*   발급 내역   : issued_coupon 의 행 (dbSlots)                              *)
(*   발급 이벤트 : "발급됐다"고 다른 시스템에 알리는 이벤트 (issuedEvents)          *)
(*   topic 은 coupon-api 가 보내는 발급 요청이다. 저장하기 전에 나가므로           *)
(*   한도로 거절되거나 다른 자리에 저장될 수 있어, 발급 이벤트로 쓸 수 없다.          *)
(*                                                                         *)
(* 설계 (트랜잭션 아웃박스)                                                     *)
(*   - 쿠폰을 저장하는 트랜잭션에서 "보낼 이벤트"도 outbox 에 함께 저장한다.          *)
(*   - 릴레이가 outbox 를 읽어 발행하고, Kafka 의 ack 를 받은 뒤에만 지운다.         *)
(*   - 이벤트의 내용은 메시지가 아니라 저장된 쿠폰에서 만든다.                       *)
(*                                                                         *)
(* 보장하는 것                                                                *)
(*   - 이벤트가 있으면 그 내용 그대로의 쿠폰이 있다.                               *)
(*   - 쿠폰이 있으면 이벤트가 이미 나갔거나 outbox 에 있고, 언젠가는 나간다.           *)
(*   - 같은 이벤트가 두 번 나갈 수는 있다. 이벤트 ID 가 같으므로 받는 쪽이 거른다.      *)
(*                                                                         *)
(* 단순화                                                                    *)
(*   - 회원 한 명만 다룬다. 총 한도로 거절되는 것도 회원별 한도로 거절되는 것과 같다.    *)
(*   - 쿠폰, 수량, outbox 저장이 한 스텝인 것은 한 트랜잭션이기 때문이다 (R04).        *)
(*   - 릴레이끼리 잠그지 않는다. 구현은 SKIP LOCKED 로 중복 발행을 줄이지만,           *)
(*     정합성은 이 잠금에 기대지 않는다.                                         *)
(*                                                                         *)
(* 설계 선택 상수                                                            *)
(*   EventSource "outbox"       : 위 설계                                   *)
(*               "request"      : 발급 요청을 발급 이벤트로 씀 (R09 까지의 구현)   *)
(*               "beforeCommit" : 저장하기 전에 직접 발행 (잘못된 설계)            *)
(*               "afterCommit"  : 저장한 뒤 직접 발행 (잘못된 설계)               *)
(*   RemoveAfterAck TRUE  : 발행을 확인한 뒤 outbox 에서 지움                   *)
(*                  FALSE : 지우고 나서 발행 (잘못된 설계)                       *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    PerMemberLimit,  \* 회원별 한도
    RequestIds,      \* 요청 ID 집합
    Consumers,       \* 발급 요청을 처리하는 컨슈머 집합
    Relays,          \* outbox 를 발행하는 릴레이 집합
    NoEvent,         \* "처리 중인 이벤트 없음"을 나타내는 모델 값
    MaxMessages,     \* 토픽에 들어오는 발급 요청 수 상한 (모델 크기 제한)
    MaxFailures,     \* 장애 횟수 상한. 장애가 끝없이 이어지지는 않는다고 본다
    EventSource,     \* 위 설명 참고
    RemoveAfterAck   \* BOOLEAN, 위 설명 참고

ASSUME
    /\ PerMemberLimit \in Nat \ {0}
    /\ MaxMessages \in Nat
    /\ MaxFailures \in Nat
    /\ EventSource \in {"outbox", "request", "beforeCommit", "afterCommit"}
    /\ RemoveAfterAck \in BOOLEAN

Slots == 1..PerMemberLimit

\* 발급 요청, 쿠폰, 발급 이벤트의 내용. Redis 가 기록을 잃으면 요청의 자리가 겹칠 수 있다 (R09).
Messages == [slot : Slots, id : RequestIds]

VARIABLES
    \* 발급 요청 (Kafka)
    topic,         \* coupon-api 가 보낸 발급 요청
    pending,       \* 오프셋이 아직 커밋되지 않은 발급 요청
    \* 컨슈머
    workerPc,      \* workerPc[c]  : 처리 단계
    workerMsg,     \* workerMsg[c] : 처리 중인 발급 요청. 저장한 뒤에는 저장한 쿠폰
    \* DB
    dbSlots,       \* 저장된 쿠폰의 집합
    outbox,        \* 아직 발행을 확인하지 못한 발급 이벤트의 집합
    \* 릴레이
    relayPc,       \* relayPc[r]    : 처리 단계
    relayEvent,    \* relayEvent[r] : 발행 중인 이벤트
    \* 발급 이벤트 (Kafka)
    issuedEvents,  \* 발행된 발급 이벤트. 같은 이벤트의 중복은 세지 않는다
    \* 모델 전용
    failures       \* 지금까지 일어난 장애 횟수

workerVars == <<workerPc, workerMsg>>
relayVars  == <<relayPc, relayEvent>>
dbVars     == <<dbSlots, outbox>>
vars       == <<topic, pending, workerVars, dbVars, relayVars, issuedEvents, failures>>

-----------------------------------------------------------------------------
FreeSlots   == {k \in Slots : ~\E d \in dbSlots : d.slot = k}
MinOf(S)    == CHOOSE x \in S : \A y \in S : x <= y

TypeOK ==
    /\ topic \subseteq Messages /\ pending \subseteq topic
    /\ workerPc   \in [Consumers -> {"idle", "early", "insert", "late", "ack"}]
    /\ workerMsg  \in [Consumers -> Messages \cup {NoEvent}]
    /\ dbSlots \subseteq Messages /\ outbox \subseteq Messages
    /\ relayPc    \in [Relays -> {"idle", "send", "remove"}]
    /\ relayEvent \in [Relays -> Messages \cup {NoEvent}]
    /\ issuedEvents \subseteq Messages
    /\ failures \in 0..MaxFailures

Init ==
    /\ topic = {} /\ pending = {}
    /\ workerPc   = [c \in Consumers |-> "idle"]
    /\ workerMsg  = [c \in Consumers |-> NoEvent]
    /\ dbSlots = {} /\ outbox = {}
    /\ relayPc    = [r \in Relays |-> "idle"]
    /\ relayEvent = [r \in Relays |-> NoEvent]
    /\ issuedEvents = {}
    /\ failures = 0

Fail == failures < MaxFailures /\ failures' = failures + 1

-----------------------------------------------------------------------------
(* coupon-api *)

\* 발급 요청을 보낸다. DB 에 저장되기 전이다.
Publish(k, id) ==
    LET m == [slot |-> k, id |-> id] IN
    /\ Cardinality(topic) < MaxMessages
    /\ m \notin topic
    /\ topic' = topic \cup {m}
    /\ pending' = pending \cup {m}
    /\ issuedEvents' = IF EventSource = "request" THEN issuedEvents \cup {m} ELSE issuedEvents
    /\ UNCHANGED <<workerVars, dbVars, relayVars, failures>>

-----------------------------------------------------------------------------
(* coupon-consumer : 발급 *)

ReceiveMessage(c, m) ==
    /\ workerPc[c] = "idle"
    /\ m \in pending
    /\ workerPc'  = [workerPc EXCEPT ![c] = IF EventSource = "beforeCommit" THEN "early" ELSE "insert"]
    /\ workerMsg' = [workerMsg EXCEPT ![c] = m]
    /\ UNCHANGED <<topic, pending, dbVars, relayVars, issuedEvents, failures>>

\* 한 트랜잭션: 쿠폰과 outbox 를 함께 저장한다. 중복이거나 한도에 닿았으면 둘 다 저장하지 않는다.
\* 자리가 겹치면 빈 자리에 저장한다 (R09).
ConsumeAndInsert(c) ==
    /\ workerPc[c] = "insert"
    /\ LET m == workerMsg[c]
           duplicate == \E d \in dbSlots : d.id = m.id
           row == IF m.slot \in FreeSlots THEN m ELSE [m EXCEPT !.slot = MinOf(FreeSlots)]
       IN
       IF duplicate \/ FreeSlots = {}
         THEN /\ workerPc' = [workerPc EXCEPT ![c] = "ack"]
              /\ UNCHANGED <<workerMsg, dbVars, pending>>
         ELSE /\ dbSlots' = dbSlots \cup {row}
              /\ outbox' = IF EventSource = "outbox" THEN outbox \cup {row} ELSE outbox
              /\ workerPc' = [workerPc EXCEPT ![c] = IF EventSource = "afterCommit" THEN "late" ELSE "ack"]
              /\ UNCHANGED <<workerMsg, pending>>
    /\ UNCHANGED <<topic, relayVars, issuedEvents, failures>>

\* 잘못된 설계: outbox 없이 컨슈머가 직접 발행한다. 저장 전이면 요청의 내용을, 저장 뒤면 쿠폰의 내용을 쓴다.
AnnounceDirect(c) ==
    /\ workerPc[c] \in {"early", "late"}
    /\ LET m == workerMsg[c] IN
       issuedEvents' = issuedEvents \cup
           (IF workerPc[c] = "early" THEN {m} ELSE {d \in dbSlots : d.id = m.id})
    /\ workerPc' = [workerPc EXCEPT ![c] = IF workerPc[c] = "early" THEN "insert" ELSE "ack"]
    /\ UNCHANGED <<topic, pending, workerMsg, dbVars, relayVars, failures>>

CommitOffset(c) ==
    /\ workerPc[c] = "ack"
    /\ pending' = pending \ {workerMsg[c]}
    /\ workerPc'  = [workerPc EXCEPT ![c] = "idle"]
    /\ workerMsg' = [workerMsg EXCEPT ![c] = NoEvent]
    /\ UNCHANGED <<topic, dbVars, relayVars, issuedEvents, failures>>

\* 장애: 컨슈머가 어느 단계에서든 죽는다. 커밋하지 않은 발급 요청은 다시 전달된다.
ConsumerCrash(c) ==
    /\ workerPc[c] # "idle"
    /\ Fail
    /\ workerPc'  = [workerPc EXCEPT ![c] = "idle"]
    /\ workerMsg' = [workerMsg EXCEPT ![c] = NoEvent]
    /\ UNCHANGED <<topic, pending, dbVars, relayVars, issuedEvents>>

-----------------------------------------------------------------------------
(* coupon-consumer : 릴레이 *)

RelayRelease(r) ==
    /\ relayPc'    = [relayPc EXCEPT ![r] = "idle"]
    /\ relayEvent' = [relayEvent EXCEPT ![r] = NoEvent]

\* 보낼 이벤트를 고른다. 잘못된 설계에서는 이때 outbox 에서 지운다.
ReadOutbox(r, e) ==
    /\ relayPc[r] = "idle"
    /\ e \in outbox
    /\ relayPc'    = [relayPc EXCEPT ![r] = "send"]
    /\ relayEvent' = [relayEvent EXCEPT ![r] = e]
    /\ outbox' = IF RemoveAfterAck THEN outbox ELSE outbox \ {e}
    /\ UNCHANGED <<topic, pending, workerVars, dbSlots, issuedEvents, failures>>

\* 발행하고 ack 를 받는다.
SendEvent(r) ==
    /\ relayPc[r] = "send"
    /\ issuedEvents' = issuedEvents \cup {relayEvent[r]}
    /\ relayPc' = [relayPc EXCEPT ![r] = "remove"]
    /\ UNCHANGED <<topic, pending, workerVars, dbVars, relayEvent, failures>>

\* 장애: 발행에 실패하거나 ack 를 받지 못한다. 이벤트는 기록됐을 수도 있다.
SendFail(r) ==
    /\ relayPc[r] = "send"
    /\ Fail
    /\ \E written \in BOOLEAN :
          issuedEvents' = IF written THEN issuedEvents \cup {relayEvent[r]} ELSE issuedEvents
    /\ RelayRelease(r)
    /\ UNCHANGED <<topic, pending, workerVars, dbVars>>

\* 발행을 확인한 이벤트를 outbox 에서 지운다.
RemoveSent(r) ==
    /\ relayPc[r] = "remove"
    /\ outbox' = outbox \ {relayEvent[r]}
    /\ RelayRelease(r)
    /\ UNCHANGED <<topic, pending, workerVars, dbSlots, issuedEvents, failures>>

\* 장애: 릴레이가 어느 단계에서든 죽는다.
RelayCrash(r) ==
    /\ relayPc[r] # "idle"
    /\ Fail
    /\ RelayRelease(r)
    /\ UNCHANGED <<topic, pending, workerVars, dbVars, issuedEvents>>

-----------------------------------------------------------------------------
Next ==
    \/ \E k \in 1..PerMemberLimit, id \in RequestIds : Publish(k, id)
    \/ \E c \in Consumers :
          \/ \E k \in 1..PerMemberLimit, id \in RequestIds : ReceiveMessage(c, [slot |-> k, id |-> id])
          \/ ConsumeAndInsert(c)
          \/ AnnounceDirect(c)
          \/ CommitOffset(c)
          \/ ConsumerCrash(c)
    \/ \E r \in Relays :
          \/ \E k \in 1..PerMemberLimit, id \in RequestIds : ReadOutbox(r, [slot |-> k, id |-> id])
          \/ SendEvent(r)
          \/ SendFail(r)
          \/ RemoveSent(r)
          \/ RelayCrash(r)

\* 컨슈머와 릴레이는 할 일이 있으면 언젠가 한다. 죽어도 다시 떠서 이어 간다.
ConsumerStep(c) == (\E m \in Messages : ReceiveMessage(c, m)) \/ ConsumeAndInsert(c)
                      \/ AnnounceDirect(c) \/ CommitOffset(c)
RelayStep(r) == (\E e \in Messages : ReadOutbox(r, e)) \/ SendEvent(r) \/ RemoveSent(r)

Spec     == Init /\ [][Next]_vars
FairSpec == /\ Spec
            /\ \A c \in Consumers : WF_vars(ConsumerStep(c))
            /\ \A r \in Relays : WF_vars(RelayStep(r))

\* 이름만 다른 상태를 하나로 보는 대칭 축소. 활성을 확인하는 모델에는 쓰지 않는다.
Symmetry == Permutations(Consumers) \cup Permutations(Relays) \cup Permutations(RequestIds)

-----------------------------------------------------------------------------
\* ★ 핵심 성질: 발급 이벤트가 있으면 그 내용 그대로의 쿠폰이 있다.
EventHasCoupon == issuedEvents \subseteq dbSlots

\* ★ 핵심 성질: 쿠폰이 있으면 이벤트가 나갔거나 outbox 에 남아 있다. 잊힌 쿠폰은 없다.
CouponHasEvent == dbSlots \subseteq issuedEvents \cup outbox

\* outbox 가 비면 발급 내역과 발급 이벤트가 정확히 같다.
ConsistentWhenDrained == outbox = {} => issuedEvents = dbSlots

\* ★ 활성: 발급된 쿠폰의 이벤트는 언젠가 나간다.
EveryCouponAnnounced == \A m \in Messages : (m \in dbSlots) ~> (m \in issuedEvents)

=============================================================================
