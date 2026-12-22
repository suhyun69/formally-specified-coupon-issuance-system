------------------------- MODULE R02_PerMemberLimit -------------------------
(***************************************************************************)
(* R02 : 회원별 한도 보장 - 동시에 여러 번 요청해도 회원별 한도 준수            *)
(*                                                                         *)
(*   보장하려는 성질: 같은 회원이 여러 서버에 동시에 몇 번을 요청해도            *)
(*   그 회원에게 발급된 쿠폰은 PerMemberLimit 장을 넘지 않는다.                *)
(*                                                                         *)
(* 자리(slot): 회원마다 1..PerMemberLimit 번 자리가 있고, 발급 한 장이 한 자리를 *)
(* 차지한다. Redis 는 빈 자리 중 가장 작은 번호를 선점하고, 이벤트에 (회원, 자리)를  *)
(* 싣고, DB 는 (coupon_id, member_id, slot) 유니크 제약으로 저장한다.          *)
(*   - 재전달된 메시지는 자리가 같으므로 DB 가 중복으로 알아본다.               *)
(*   - 자리 번호가 PerMemberLimit 까지뿐이라 유니크 제약이 곧 회원별 한도의      *)
(*     최종 방어선이 된다. Redis 가 데이터를 잃어도 성립한다.                   *)
(*   PerMemberLimit = 1 이면 자리는 늘 1 번이므로 유니크 제약은                *)
(*   (coupon_id, member_id) 와 같다. 이것이 현재 구현이다.                    *)
(*                                                                         *)
(* R01 과의 관계                                                            *)
(*   - 총 한도와 회원 여부 확인은 R01 이 다루므로 여기서는 뺐다. 둘은 요청을       *)
(*     거절하거나 INSERT 를 막기만 하므로, 이것이 없어 더 많은 실행을 허용하는     *)
(*     이 명세가 안전하면 함께 있을 때도 회원별 한도는 지켜진다.                *)
(*   - R01 은 회원당 1장을 전제한다. PerMemberLimit > 1 로 운영하려면 R01 도     *)
(*     자리 단위로 넓혀야 한다.                                              *)
(*                                                                         *)
(* 설계 선택 상수 (FALSE 는 반례용 잘못된 설계)                                *)
(*   AtomicReserve  TRUE : 회원의 자리 확인과 선점을 Lua 스크립트 하나로 실행    *)
(*                  FALSE: 자리를 읽고 나서 따로 기록 (check-then-act)         *)
(*   DbMemberGuard  TRUE : DB (coupon_id, member_id, slot) 유니크 제약         *)
(*                  FALSE: DB 는 받은 이벤트를 그대로 INSERT                   *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, Sequences, TLC

CONSTANTS
    PerMemberLimit,     \* 회원 한 명이 받을 수 있는 최대 수량 (현재 구현은 1)
    Users,              \* 발급을 요청하는 회원 집합
    Servers,            \* 동시에 요청을 처리하는 coupon-api 워커 집합
    NoUser,             \* "처리 중인 사용자 없음"을 나타내는 모델 값
    MaxRedelivery,      \* Kafka 재전달 횟수 상한
    MaxPublishAttempts, \* Kafka 발행을 시도하는 최대 횟수
    MaxRedisDataLoss,   \* Redis 데이터 유실 장애가 일어나는 횟수 상한 (0 = 유실 없음)
    AtomicReserve,      \* BOOLEAN, 위 설명 참고
    DbMemberGuard       \* BOOLEAN, 위 설명 참고

ASSUME
    /\ PerMemberLimit \in Nat \ {0}
    /\ Servers # {}
    /\ NoUser \notin Users
    /\ MaxRedelivery \in Nat
    /\ MaxPublishAttempts \in Nat \ {0}
    /\ MaxRedisDataLoss \in Nat
    /\ AtomicReserve \in BOOLEAN
    /\ DbMemberGuard \in BOOLEAN

Slots  == 1..PerMemberLimit
NoSlot == 0

PCs == {"idle",     \* 요청 대기
        "reserve",  \* Redis 선점 시도 (원자 or 읽기 단계)
        "write",    \* (나이브 전용) 읽은 값을 근거로 기록
        "publish"}  \* Kafka 발행

Messages == [user : Users, slot : Slots]

VARIABLES
    \* coupon-api 인스턴스 상태
    pc,             \* pc[s]      : 서버 s 의 처리 단계
    req,            \* req[s]     : 서버 s 가 처리 중인 회원
    reqSlot,        \* reqSlot[s] : 선점한 자리 (나이브에서는 읽어 둔 빈 자리)
    publishAttempts,\* publishAttempts[s] : 결과가 불확실하게 끝난 발행 시도 횟수
    \* Redis
    redisSlots,     \* redisSlots[u] : 회원 u 가 선점한 자리 집합
    redisDataLosses,\* 지금까지 일어난 Redis 데이터 유실 횟수
    \* Kafka
    topic,          \* 발행된 발급 이벤트 (회원, 자리) 의 로그
    offset,         \* 컨슈머가 커밋한 오프셋
    inFlight,       \* 처리했지만 아직 커밋하지 않은 메시지가 있는가
    redeliveries,   \* 지금까지 발생한 재전달 횟수
    \* DB
    dbSlots,        \* dbSlots[u]       : 회원 u 에게 발급된 자리 집합
    dbMemberCount   \* dbMemberCount[u] : 회원 u 의 발급 행 수 (= 실제로 받은 쿠폰 수)

serverVars == <<pc, req, reqSlot, publishAttempts>>
redisVars  == <<redisSlots, redisDataLosses>>
kafkaVars  == <<topic, offset, inFlight, redeliveries>>
dbVars     == <<dbSlots, dbMemberCount>>
vars       == <<serverVars, redisVars, kafkaVars, dbVars>>

-----------------------------------------------------------------------------
TypeOK ==
    /\ pc      \in [Servers -> PCs]
    /\ req     \in [Servers -> Users \cup {NoUser}]
    /\ reqSlot \in [Servers -> Slots \cup {NoSlot}]
    /\ publishAttempts \in [Servers -> 0..MaxPublishAttempts]
    /\ redisSlots \in [Users -> SUBSET Slots]
    /\ redisDataLosses \in 0..MaxRedisDataLoss
    /\ topic \in Seq(Messages)
    /\ offset \in 0..Len(topic)
    /\ inFlight \in BOOLEAN
    /\ redeliveries \in 0..MaxRedelivery
    /\ dbSlots \in [Users -> SUBSET Slots]
    /\ dbMemberCount \in [Users -> Nat]

Init ==
    /\ pc      = [s \in Servers |-> "idle"]
    /\ req     = [s \in Servers |-> NoUser]
    /\ reqSlot = [s \in Servers |-> NoSlot]
    /\ publishAttempts = [s \in Servers |-> 0]
    /\ redisSlots = [u \in Users |-> {}]
    /\ redisDataLosses = 0
    /\ topic = << >>
    /\ offset = 0
    /\ inFlight = FALSE
    /\ redeliveries = 0
    /\ dbSlots = [u \in Users |-> {}]
    /\ dbMemberCount = [u \in Users |-> 0]

Finish(s) ==
    /\ pc'      = [pc EXCEPT ![s] = "idle"]
    /\ req'     = [req EXCEPT ![s] = NoUser]
    /\ reqSlot' = [reqSlot EXCEPT ![s] = NoSlot]
    /\ publishAttempts' = [publishAttempts EXCEPT ![s] = 0]

FreeSlots(u) == Slots \ redisSlots[u]
MinOf(S)     == CHOOSE x \in S : \A y \in S : x <= y

\* 서버 s 가 지금 처리 중인 발급 이벤트
Message(s) == [user |-> req[s], slot |-> reqSlot[s]]

-----------------------------------------------------------------------------
(* coupon-api *)

\* 회원 u 의 발급 요청이 서버 s 에 도착. 같은 회원의 요청이 여러 서버에서 동시에 처리될 수 있다.
Request(s, u) ==
    /\ pc[s] = "idle"
    /\ pc'  = [pc EXCEPT ![s] = "reserve"]
    /\ req' = [req EXCEPT ![s] = u]
    /\ UNCHANGED <<reqSlot, publishAttempts, redisVars, kafkaVars, dbVars>>

\* [안전한 설계] Redis Lua 스크립트: 하나의 원자 스텝
\*   if 회원 u 의 빈 자리가 없음  -> 회원별 한도 초과로 거절
\*   else 가장 작은 빈 자리를 선점 -> OK
ReserveAtomic(s) ==
    /\ AtomicReserve
    /\ pc[s] = "reserve"
    /\ LET u == req[s] IN
       IF FreeSlots(u) = {}
         THEN /\ Finish(s)
              /\ UNCHANGED redisVars
         ELSE LET slot == MinOf(FreeSlots(u)) IN
              /\ redisSlots' = [redisSlots EXCEPT ![u] = @ \cup {slot}]
              /\ reqSlot' = [reqSlot EXCEPT ![s] = slot]
              /\ pc' = [pc EXCEPT ![s] = "publish"]
              /\ UNCHANGED <<req, publishAttempts, redisDataLosses>>
    /\ UNCHANGED <<kafkaVars, dbVars>>

\* [잘못된 설계] 1단계: 빈 자리를 읽어 두기만 한다.
ReadSlot(s) ==
    /\ ~AtomicReserve
    /\ pc[s] = "reserve"
    /\ IF FreeSlots(req[s]) = {}
         THEN Finish(s)
         ELSE /\ reqSlot' = [reqSlot EXCEPT ![s] = MinOf(FreeSlots(req[s]))]
              /\ pc' = [pc EXCEPT ![s] = "write"]
              /\ UNCHANGED <<req, publishAttempts>>
    /\ UNCHANGED <<redisVars, kafkaVars, dbVars>>

\* [잘못된 설계] 2단계: 읽어 둔 (이미 낡았을 수 있는) 자리를 다시 확인하지 않고 기록한다.
WriteSlot(s) ==
    /\ pc[s] = "write"
    /\ redisSlots' = [redisSlots EXCEPT ![req[s]] = @ \cup {reqSlot[s]}]
    /\ pc' = [pc EXCEPT ![s] = "publish"]
    /\ UNCHANGED <<req, reqSlot, publishAttempts, redisDataLosses, kafkaVars, dbVars>>

\* Kafka 발행 성공: 브로커 ack 를 받음.
Publish(s) ==
    /\ pc[s] = "publish"
    /\ publishAttempts[s] < MaxPublishAttempts
    /\ topic' = Append(topic, Message(s))
    /\ Finish(s)
    /\ UNCHANGED <<offset, inFlight, redeliveries, redisVars, dbVars>>

\* Kafka 발행이 확실히 실패 -> 선점한 자리만 되돌린다. 앞서 불확실한 시도가 없었을 때만 (R01 과 같음).
\* 그 사이 Redis 가 이 자리를 잃었으면 지울 것이 없어 아무것도 바뀌지 않는다.
PublishFailCompensate(s) ==
    /\ pc[s] = "publish"
    /\ publishAttempts[s] = 0
    /\ redisSlots' = [redisSlots EXCEPT ![req[s]] = @ \ {reqSlot[s]}]
    /\ Finish(s)
    /\ UNCHANGED <<redisDataLosses, kafkaVars, dbVars>>

\* 결과가 불확실한 발행 실패. 보상하지 않고 같은 (회원, 자리) 를 다시 발행한다.
PublishAmbiguousFailure(s) ==
    /\ pc[s] = "publish"
    /\ publishAttempts[s] < MaxPublishAttempts
    /\ \E written \in BOOLEAN :
          topic' = IF written THEN Append(topic, Message(s)) ELSE topic
    /\ publishAttempts' = [publishAttempts EXCEPT ![s] = @ + 1]
    /\ UNCHANGED <<pc, req, reqSlot, offset, inFlight, redeliveries, redisVars, dbVars>>

\* 불확실한 실패 뒤 선점을 유지한 채 발행을 포기 (PUBLISH_PENDING).
PublishGiveUp(s) ==
    /\ pc[s] = "publish"
    /\ publishAttempts[s] > 0
    /\ Finish(s)
    /\ UNCHANGED <<redisVars, kafkaVars, dbVars>>

\* coupon-api 인스턴스가 처리 도중 죽음. 선점은 보상되지 않는다.
ServerCrash(s) ==
    /\ pc[s] # "idle"
    /\ Finish(s)
    /\ UNCHANGED <<redisVars, kafkaVars, dbVars>>

-----------------------------------------------------------------------------
(* Redis 장애 *)

\* Redis 가 선점한 자리 일부를 잃는다. 이미 발급한 자리가 다시 비어 같은 회원이 또 선점할 수 있다.
RedisDataLoss ==
    /\ redisDataLosses < MaxRedisDataLoss
    /\ \E remaining \in [Users -> SUBSET Slots] :
          /\ \A u \in Users : remaining[u] \subseteq redisSlots[u]
          /\ remaining # redisSlots
          /\ redisSlots' = remaining
    /\ redisDataLosses' = redisDataLosses + 1
    /\ UNCHANGED <<serverVars, kafkaVars, dbVars>>

-----------------------------------------------------------------------------
(* coupon-consumer (Kafka -> DB) *)

\* 다음 메시지를 가져와 DB 에 INSERT. (회원, 자리) 가 이미 있으면 유니크 제약 위반으로 무시한다.
ConsumeAndInsert ==
    /\ ~inFlight
    /\ offset < Len(topic)
    /\ LET m == topic[offset + 1] IN
       IF DbMemberGuard /\ m.slot \in dbSlots[m.user]
         THEN UNCHANGED dbVars
         ELSE /\ dbSlots' = [dbSlots EXCEPT ![m.user] = @ \cup {m.slot}]
              /\ dbMemberCount' = [dbMemberCount EXCEPT ![m.user] = @ + 1]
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
          \/ ReserveAtomic(s)
          \/ ReadSlot(s)
          \/ WriteSlot(s)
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
Symmetry == Permutations(Servers) \cup Permutations(Users)

-----------------------------------------------------------------------------
(* 안전성 (Safety) *)

\* ★ 핵심 성질: 어떤 회원도 실제로(DB) PerMemberLimit 장보다 많이 받지 않는다.
MemberLimit == \A u \in Users : dbMemberCount[u] <= PerMemberLimit

\* 발급 행 수는 서로 다른 자리 수와 같다. 한 자리로 두 장이 발급되지 않는다.
NoDuplicateSlot == \A u \in Users : dbMemberCount[u] = Cardinality(dbSlots[u])

\* 두 요청이 같은 자리를 동시에 갖지 않고, 이미 발행된 자리를 새 요청이 다시 받지 않는다.
\* 동시 요청에서 Redis 원자 선점이 지키는 성질이다. Redis 가 자리를 잃으면 다시 내줄 수 있으므로
\* 유실이 없었던 동안만 요구한다. 유실이 있어도 MemberLimit 은 DbMemberGuard 가 지킨다.
SlotExclusive ==
    redisDataLosses = 0 =>
        \A s \in Servers : pc[s] = "publish" =>
            /\ \A t \in Servers \ {s} : pc[t] = "publish" => Message(t) # Message(s)
            /\ publishAttempts[s] = 0 => \A i \in 1..Len(topic) : topic[i] # Message(s)

\* 토픽의 메시지는 모두 선점된 자리의 것이다. (Redis 유실이 없었던 동안)
TopicOnlyReserved ==
    redisDataLosses = 0 =>
        \A i \in 1..Len(topic) : topic[i].slot \in redisSlots[topic[i].user]

\* DB 에 발급된 자리는 모두 선점된 자리다. (Redis 유실이 없었던 동안)
IssuedOnlyIfReserved ==
    redisDataLosses = 0 => \A u \in Users : dbSlots[u] \subseteq redisSlots[u]

\* 회원별 발급 수는 줄지 않는다 (발급된 쿠폰이 회수되지 않는다).
IssuedMonotonic == [][\A u \in Users : dbMemberCount'[u] >= dbMemberCount[u]]_dbMemberCount

=============================================================================
