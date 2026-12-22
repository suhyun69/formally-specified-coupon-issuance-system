--------------------------- MODULE R04_Atomicity ---------------------------
(***************************************************************************)
(* R04 : 원자성 - 발급 수량 차감과 쿠폰 생성의 성공·실패 일치                    *)
(*                                                                         *)
(*   수량 차감 : campaign.issued 를 1 올린다 (남은 수량 = Limit - dbCount)     *)
(*   쿠폰 생성 : issued_coupon 에 행을 하나 넣는다                             *)
(*   둘은 서로 다른 SQL 문장이다. 그 사이에 죽거나, 한쪽만 실패하거나,            *)
(*   여러 컨슈머가 동시에 실행해도 둘 다 반영되거나 둘 다 반영되지 않아야 한다.     *)
(*                                                                         *)
(* 설계                                                                     *)
(*   - 두 문장을 한 DB 트랜잭션에서 실행하고, 둘 다 성공했을 때만 커밋한다.        *)
(*   - 남은 수량이 없으면 먼저 넣은 쿠폰도 롤백한다.                             *)
(*   - 오프셋은 커밋이나 롤백이 끝난 뒤에만 커밋한다. 도중에 실패한 메시지는         *)
(*     다시 전달되고, 끝내 실패하면 DLT 에 남는다.                              *)
(*                                                                         *)
(* 다른 명세와의 관계                                                         *)
(*   R01 ~ R03 은 ConsumeAndInsert 를 쪼개지지 않는 한 스텝으로 둔다. 이 명세는   *)
(*   그 스텝의 안쪽을 SQL 문장과 커밋으로 나누어, 그 가정이 성립함을 확인한다.      *)
(*   Redis 의 선점 수량은 다루지 않는다. Redis 와 DB 는 한 트랜잭션으로 묶을 수     *)
(*   없어, 선점만 남고 쿠폰이 없는 경우가 생길 수 있다 (R01 의 PublishGiveUp,     *)
(*   ServerCrash). 이때는 덜 발급될 수는 있어도 더 발급되지는 않는다.              *)
(*                                                                         *)
(* 설계 선택 상수                                                            *)
(*   SingleTransaction TRUE : 두 문장을 한 트랜잭션에서 실행                     *)
(*                     FALSE: 문장마다 따로 커밋 (잘못된 설계)                   *)
(*   RollbackOnReject  TRUE : 수량이 없으면 쿠폰 생성도 롤백                     *)
(*                     FALSE: 수량 차감 실패를 무시하고 커밋 (잘못된 설계)         *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    Limit,             \* 캠페인의 총 발급 한도
    IssueEvents,       \* 토픽에 있는 발급 이벤트 집합. 이벤트마다 (회원, 자리) 와 요청 ID 가 다르다
    Consumers,         \* 이벤트를 동시에 처리하는 컨슈머 집합. 리밸런스 중에는 같은 이벤트도 겹칠 수 있다
    NoEvent,           \* "처리 중인 이벤트 없음"을 나타내는 모델 값
    SingleTransaction, \* BOOLEAN, 위 설명 참고
    RollbackOnReject   \* BOOLEAN, 위 설명 참고

ASSUME
    /\ Limit \in Nat \ {0}
    /\ IsFiniteSet(IssueEvents)
    /\ Consumers # {}
    /\ NoEvent \notin IssueEvents
    /\ SingleTransaction \in BOOLEAN
    /\ RollbackOnReject \in BOOLEAN

TxPCs == {"idle",    \* 메시지 대기
          "take",    \* 쿠폰을 넣었고, 수량 차감을 시도할 차례
          "commit",  \* 두 문장이 끝났고, 커밋할 차례
          "ack"}     \* 커밋이나 롤백이 끝났고, 오프셋을 커밋할 차례

VARIABLES
    \* 컨슈머와 그 트랜잭션의 상태. 커밋 전의 변경은 다른 트랜잭션에 보이지 않는다.
    txPc,        \* txPc[c]       : 컨슈머 c 의 처리 단계
    txEvent,     \* txEvent[c]    : 처리 중인 이벤트
    txCoupon,    \* txCoupon[c]   : 아직 커밋하지 않은 쿠폰 INSERT 가 있는가
    txQuantity,  \* txQuantity[c] : 아직 커밋하지 않은 수량 차감이 있는가 (campaign 행 잠금을 쥐고 있음)
    \* Kafka
    pending,     \* 오프셋이 아직 커밋되지 않은 이벤트 집합
    deadLetters, \* 재전달을 모두 소진해 DLT 로 간 이벤트 집합
    \* DB 에 커밋된 상태
    dbCount,     \* 차감된 수량 (campaign.issued)
    dbSlots      \* 생성된 쿠폰 (issued_coupon 의 행 집합)

txVars == <<txPc, txEvent, txCoupon, txQuantity>>
vars   == <<txVars, pending, deadLetters, dbCount, dbSlots>>

-----------------------------------------------------------------------------
TypeOK ==
    /\ txPc       \in [Consumers -> TxPCs]
    /\ txEvent    \in [Consumers -> IssueEvents \cup {NoEvent}]
    /\ txCoupon   \in [Consumers -> BOOLEAN]
    /\ txQuantity \in [Consumers -> BOOLEAN]
    /\ pending     \subseteq IssueEvents
    /\ deadLetters \subseteq IssueEvents
    /\ dbCount \in 0..Cardinality(IssueEvents)
    /\ dbSlots \subseteq IssueEvents

Init ==
    /\ txPc       = [c \in Consumers |-> "idle"]
    /\ txEvent    = [c \in Consumers |-> NoEvent]
    /\ txCoupon   = [c \in Consumers |-> FALSE]
    /\ txQuantity = [c \in Consumers |-> FALSE]
    /\ pending = IssueEvents
    /\ deadLetters = {}
    /\ dbCount = 0
    /\ dbSlots = {}

\* 커밋하지 않은 변경을 버린다.
Discard(c) ==
    /\ txCoupon'   = [txCoupon EXCEPT ![c] = FALSE]
    /\ txQuantity' = [txQuantity EXCEPT ![c] = FALSE]

Release(c) ==
    /\ txPc'    = [txPc EXCEPT ![c] = "idle"]
    /\ txEvent' = [txEvent EXCEPT ![c] = NoEvent]

-----------------------------------------------------------------------------
\* 이벤트 e 를 받아 트랜잭션을 시작하고 쿠폰을 넣는다. 이미 있는 쿠폰이면 유니크 제약 위반으로 끝난다.
\* 다른 트랜잭션이 같은 쿠폰을 넣고 아직 커밋하지 않았으면 DB 가 그 트랜잭션이 끝날 때까지 기다리게 한다.
InsertCoupon(c, e) ==
    /\ txPc[c] = "idle"
    /\ e \in pending
    /\ \A o \in Consumers : ~(txCoupon[o] /\ txEvent[o] = e)
    /\ txEvent' = [txEvent EXCEPT ![c] = e]
    /\ IF e \in dbSlots
         THEN /\ txPc' = [txPc EXCEPT ![c] = "ack"]
              /\ UNCHANGED <<txCoupon, dbSlots>>
         ELSE /\ txPc' = [txPc EXCEPT ![c] = "take"]
              /\ IF SingleTransaction
                   THEN /\ txCoupon' = [txCoupon EXCEPT ![c] = TRUE]
                        /\ UNCHANGED dbSlots
                   ELSE /\ dbSlots' = dbSlots \cup {e}
                        /\ UNCHANGED txCoupon
    /\ UNCHANGED <<txQuantity, pending, deadLetters, dbCount>>

\* 수량 차감: UPDATE ... SET issued = issued + 1 WHERE issued < Limit
\* 다른 트랜잭션이 campaign 행을 고치고 아직 커밋하지 않았으면 기다린다 (행 잠금).
TakeQuantity(c) ==
    /\ txPc[c] = "take"
    /\ \A o \in Consumers : ~txQuantity[o]
    /\ IF dbCount < Limit
         THEN /\ txPc' = [txPc EXCEPT ![c] = "commit"]
              /\ IF SingleTransaction
                   THEN /\ txQuantity' = [txQuantity EXCEPT ![c] = TRUE]
                        /\ UNCHANGED dbCount
                   ELSE /\ dbCount' = dbCount + 1
                        /\ UNCHANGED txQuantity
              /\ UNCHANGED txCoupon
         ELSE IF RollbackOnReject
           THEN /\ txPc' = [txPc EXCEPT ![c] = "ack"]
                /\ Discard(c)
                /\ UNCHANGED dbCount
           ELSE /\ txPc' = [txPc EXCEPT ![c] = "commit"]
                /\ UNCHANGED <<txCoupon, txQuantity, dbCount>>
    /\ UNCHANGED <<txEvent, pending, deadLetters, dbSlots>>

\* 커밋: 이 트랜잭션의 변경이 한꺼번에 반영된다.
CommitIssue(c) ==
    /\ txPc[c] = "commit"
    /\ dbSlots' = IF txCoupon[c] THEN dbSlots \cup {txEvent[c]} ELSE dbSlots
    /\ dbCount' = IF txQuantity[c] THEN dbCount + 1 ELSE dbCount
    /\ Discard(c)
    /\ txPc' = [txPc EXCEPT ![c] = "ack"]
    /\ UNCHANGED <<txEvent, pending, deadLetters>>

\* 장애: 어느 단계에서든 SQL 오류가 나거나 컨슈머가 죽는다. DB 는 커밋되지 않은 변경을 버리고,
\* 오프셋을 커밋하지 않았으므로 Kafka 가 같은 이벤트를 다시 전달한다.
IssueFail(c) ==
    /\ txPc[c] # "idle"
    /\ Discard(c)
    /\ Release(c)
    /\ UNCHANGED <<pending, deadLetters, dbCount, dbSlots>>

\* 재전달을 모두 소진한 이벤트를 DLT 로 보내고 오프셋을 커밋한다.
DeadLetter(c) ==
    /\ txPc[c] \in {"take", "commit"}
    /\ deadLetters' = deadLetters \cup {txEvent[c]}
    /\ pending' = pending \ {txEvent[c]}
    /\ Discard(c)
    /\ Release(c)
    /\ UNCHANGED <<dbCount, dbSlots>>

\* 오프셋 커밋.
CommitOffset(c) ==
    /\ txPc[c] = "ack"
    /\ pending' = pending \ {txEvent[c]}
    /\ Release(c)
    /\ UNCHANGED <<txCoupon, txQuantity, deadLetters, dbCount, dbSlots>>

-----------------------------------------------------------------------------
Next ==
    \/ \E c \in Consumers, e \in IssueEvents : InsertCoupon(c, e)
    \/ \E c \in Consumers :
          \/ TakeQuantity(c)
          \/ CommitIssue(c)
          \/ IssueFail(c)
          \/ DeadLetter(c)
          \/ CommitOffset(c)

Spec == Init /\ [][Next]_vars

\* 대칭 축소용 (cfg 의 SYMMETRY).
Symmetry == Permutations(Consumers) \cup Permutations(IssueEvents)

-----------------------------------------------------------------------------
(* 안전성 (Safety) *)

\* ★ 핵심 성질: 차감된 수량과 생성된 쿠폰 수는 언제 들여다봐도 같다.
QuantityMatchesCoupons == dbCount = Cardinality(dbSlots)

\* 한 스텝에서 쿠폰이 늘면 수량도 그만큼 차감되고, 한쪽만 바뀌는 일은 없다.
IssueAllOrNothing ==
    [][dbCount' - dbCount = Cardinality(dbSlots') - Cardinality(dbSlots)]_<<dbCount, dbSlots>>

NoOverIssuance == Cardinality(dbSlots) <= Limit

\* 실패한 발급은 흔적 없이 사라지지 않는다. 처리가 끝난 이벤트는 쿠폰이 됐거나, DLT 에 남았거나,
\* 수량이 모두 소진돼 거절된 것이다.
EveryEventAccountedFor ==
    \A e \in IssueEvents : e \in pending \cup dbSlots \cup deadLetters \/ dbCount >= Limit

=============================================================================
