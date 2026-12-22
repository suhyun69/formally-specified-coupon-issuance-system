package com.coupon.common.tla.conformance;

import java.util.Map;
import java.util.Set;

/**
 * R01 ~ R10 명세의 모든 이름이 어느 모듈에서 구현되는지, 혹은 왜 코드에 없는지를 한곳에 적은 대응표.
 * <ul>
 *   <li>각 모듈의 적합성 테스트는 자기 몫의 이름이 실제 코드에 어노테이션으로 붙어 있는지 확인한다.</li>
 *   <li>coupon-common 의 커버리지 테스트는 이 표가 명세의 모든 이름을 빠짐없이 덮는지 확인한다.</li>
 * </ul>
 * docs/spec-mapping.md 가 이 표를 사람이 읽기 좋게 풀어 쓴 문서다.
 */
public final class TlaMapping {

    // ---------------------------------------------------------------- 액션 (Next 의 갈래)

    public static final Set<String> MEMBER_API_ACTIONS = Set.of(
            "CheckMember", "ChangeGrade");

    public static final Set<String> COUPON_API_ACTIONS = Set.of(
            "Request",
            "CheckMember",
            "CheckEligibility",
            "ReserveAtomic",
            "Publish",
            "PublishFailCompensate",
            "PublishAmbiguousFailure",
            "PublishGiveUp",
            "SettleReservation",
            "ClaimPending",
            "RepublishPending",
            "SettlePending",
            "BeginRenew",
            "ReceiveState",
            "LookupResult",
            "LookupFail");

    public static final Set<String> COUPON_CONSUMER_ACTIONS = Set.of(
            "ConsumeAndInsert",
            "InsertCoupon",
            "TakeQuantity",
            "CommitIssue",
            "DeadLetter",
            "CommitOffset",
            "PauseCampaign",
            "ResumeCampaign",
            "EndCampaign",
            "ConfirmStop",
            "ReadState",
            "ReceiveMessage",
            "ReadOutbox",
            "SendEvent",
            "RemoveSent");

    /** 코드로 구현하지 않는 액션과 그 이유. */
    public static final Map<String, String> MODEL_ONLY_ACTIONS = Map.ofEntries(
            Map.entry("ReadStock", "잘못된 설계(AtomicReserve = FALSE) 전용. 구현은 ReserveAtomic 만 쓴다"),
            Map.entry("WriteStock", "잘못된 설계(AtomicReserve = FALSE) 전용"),
            Map.entry("ReadSlot", "R02 의 잘못된 설계(AtomicReserve = FALSE) 전용"),
            Map.entry("WriteSlot", "R02 의 잘못된 설계(AtomicReserve = FALSE) 전용"),
            Map.entry("PublishAmbiguousFailureCompensate", "잘못된 설계(CompensateOnAmbiguousFailure = TRUE) 전용"),
            Map.entry("ServerCrash", "장애: coupon-api 프로세스 종료. 코드가 아니라 환경이 일으킨다"),
            Map.entry("ConsumerCrash", "장애: 오프셋 커밋 전 컨슈머 종료. Kafka 가 재전달한다"),
            Map.entry("IssueFail", "장애: 발급 트랜잭션 도중의 SQL 오류나 컨슈머 종료. DB 가 롤백하고 Kafka 가 재전달한다"),
            Map.entry("RecoverFail", "장애: 복구 작업의 발행 실패나 종료. 미확인 목록에 남아 다음 번에 다시 고른다"),
            Map.entry("RedisDataLoss", "장애: Redis 재시작·장애 조치·키 삭제로 선점 데이터 유실"),
            Map.entry("Answer", "HTTP 응답을 보냄. 서블릿 컨테이너가 한다"),
            Map.entry("CloseCampaign", "R08 의 단순화. 기간 종료, 중지, 자격 변경을 하나로 줄인 것"),
            Map.entry("CheckDuplicateEarly", "R09 의 잘못된 설계(Dedup = checkThenInsert) 전용"),
            Map.entry("RewindOffset", "장애 또는 운영 작업: 오프셋 유실이나 되감기"),
            Map.entry("AnnounceDirect", "R10 의 잘못된 설계(EventSource = beforeCommit, afterCommit) 전용"),
            Map.entry("SendFail", "장애: 발급 이벤트의 발행 실패나 ack 유실. outbox 에 남아 다음 번에 다시 보낸다"),
            Map.entry("RelayCrash", "장애: 릴레이 종료. DB 가 롤백해 outbox 에 그대로 남는다"),
            Map.entry("Tick", "시간의 흐름"),
            Map.entry("CheckPeriodEarly", "R06 의 잘못된 설계(PeriodCheck = beforeReserve) 전용"));

    // ---------------------------------------------------------------- 변수

    public static final Set<String> COMMON_VARIABLES = Set.of(
            "topic", "issuedEvents");

    public static final Set<String> MEMBER_API_VARIABLES = Set.of(
            "grade");

    public static final Set<String> COUPON_API_VARIABLES = Set.of(
            "pc", "req", "reqId", "reqSlot", "replaying", "publishAttempts", "redisCount", "redisSlots",
            "redisPending", "recMsg", "eligible", "lease");

    public static final Set<String> COUPON_CONSUMER_VARIABLES = Set.of(
            "offset", "redeliveries", "dbCount", "dbSlots", "dbMemberCount", "deadLetters",
            "campaignState", "stoppedAt", "outbox");

    public static final Map<String, String> MODEL_ONLY_VARIABLES = Map.ofEntries(
            Map.entry("seenCount", "잘못된 설계(ReadStock/WriteStock) 전용"),
            Map.entry("inFlight", "INSERT 후 오프셋 커밋 전 구간. Kafka 컨슈머 내부 상태라 코드 변수가 없다"),
            Map.entry("txPc", "R04 의 트랜잭션 진행 단계. DB 세션 내부 상태라 코드 변수가 없다"),
            Map.entry("txEvent", "R04 의 트랜잭션이 처리 중인 이벤트. insert 의 매개변수다"),
            Map.entry("txCoupon", "커밋하지 않은 INSERT. DB 세션 내부 상태"),
            Map.entry("txQuantity", "커밋하지 않은 UPDATE 와 행 잠금. DB 세션 내부 상태"),
            Map.entry("pending", "오프셋이 커밋되지 않은 메시지. Kafka 가 관리한다"),
            Map.entry("recPc", "복구 작업의 진행 단계. PendingReservationReconciler 의 실행 위치라 코드 변수가 없다"),
            Map.entry("requests", "도착한 요청 수. 모델 크기를 제한하기 위한 변수"),
            Map.entry("redisDataLosses", "장애 주입 횟수를 세는 모델 변수"),
            Map.entry("approved", "R05 의 검증용 기록. 처리할 때 실제로 대상이었던 요청의 집합"),
            Map.entry("falseRejection", "R05 의 검증용 기록. 쿠폰이 발급될 요청을 거절한 적이 있는가"),
            Map.entry("now", "Redis 시계. reserve_atomic.lua 가 TIME 으로 읽는다"),
            Map.entry("reservedAt", "R06 의 검증용 기록. 새 자리를 선점한 요청과 그 시각"),
            Map.entry("stopConfirmed", "중지·종료가 성공으로 응답했는가. 클라이언트가 아는 사실이라 코드 변수가 없다"),
            Map.entry("readFrom", "상태를 읽기 전의 시각. CampaignClient 의 지역 변수다"),
            Map.entry("answer", "아직 도착하지 않은 HTTP 응답"),
            Map.entry("reservedOpen", "R07 의 검증용 기록. 멈췄다고 응답하기 전에 선점한 요청"),
            Map.entry("reservedStopped", "R07 의 검증용 기록. 멈췄다고 응답한 뒤에 선점한 적이 있는가"),
            Map.entry("stateChanges", "상태가 바뀐 횟수. 모델 크기를 제한하기 위한 변수"),
            Map.entry("open", "R08 의 단순화. 새로 발급할 수 있는 캠페인인가"),
            Map.entry("outcome", "이 요청에 할 답. CouponIssueService#issue 의 지역 변수다"),
            Map.entry("issuedBefore", "R08 의 검증용 기록. 요청이 도착할 때 이미 발급돼 있었는가"),
            Map.entry("lookupFailed", "R08 의 검증용 기록. DB 확인에 실패했는가"),
            Map.entry("workerPc", "컨슈머의 처리 단계. onMessage 의 실행 위치라 코드 변수가 없다"),
            Map.entry("workerMsg", "처리 중인 발급 요청. onMessage 의 매개변수다"),
            Map.entry("relayPc", "릴레이의 진행 단계. IssuedEventRelay 의 실행 위치라 코드 변수가 없다"),
            Map.entry("relayEvent", "발행 중인 이벤트. IssuedEventRelay 의 지역 변수다"),
            Map.entry("failures", "장애 횟수. 모델 크기를 제한하기 위한 변수"),
            Map.entry("workerPos", "처리 중인 메시지의 위치. onMessage 의 매개변수다"),
            Map.entry("memory", "R09 의 잘못된 설계(Dedup = memory) 전용"),
            Map.entry("seenOffsets", "R09 의 잘못된 설계(Dedup = offset) 전용"),
            Map.entry("dbRows", "issued_coupon 의 행. 중복 발급을 셀 수 있도록 dbSlots 를 행 수로 바꾼 것"),
            Map.entry("duplicates", "R09 의 검증용 기록. DUPLICATE_IGNORED 로 끝난 이벤트"),
            Map.entry("rejected", "R09 의 검증용 기록. 거절로 끝난 이벤트. 코드는 ERROR 로그로 남긴다"),
            Map.entry("rewinds", "오프셋이 되돌아간 횟수. 모델 크기를 제한하기 위한 변수"),
            Map.entry("gradeChanges", "등급이 바뀐 횟수. 모델 크기를 제한하기 위한 변수"));

    // ---------------------------------------------------------------- 상수

    public static final Set<String> MEMBER_API_CONSTANTS = Set.of(
            "Members", "Grades");

    public static final Set<String> COUPON_API_CONSTANTS = Set.of(
            "Limit", "PerMemberLimit", "Users", "RequestIds", "Servers", "MaxPublishAttempts", "AtomicReserve",
            "CompensateOnAmbiguousFailure", "ReplayByRequestId", "CompensateReplayed",
            "Reconcilers", "RecoverPending", "MarkOnClaim", "SettleAfterAck",
            "EligibleGrades", "EligibilityCheck", "ReplayIneligible",
            "OpensAt", "ClosesAt", "PeriodCheck", "ReplayOutsidePeriod",
            "Lease", "StateCheck", "LeaseFromReadStart", "ReplayWhenStopped",
            "LookupBy", "UnavailableOnLookupFail");

    public static final Set<String> COUPON_CONSUMER_CONSTANTS = Set.of(
            "Limit", "PerMemberLimit", "MaxRedelivery", "IdempotentConsumer", "DbLimitGuard", "DbMemberGuard",
            "DbRequestGuard", "IssueEvents", "Consumers", "SingleTransaction", "RollbackOnReject", "EligibleGrades",
            "OpensAt", "ClosesAt", "Lease", "WaitForLease",
            "Dedup", "DuplicateBy", "SlotConflict", "CommitAfterProcess",
            "Relays", "EventSource", "RemoveAfterAck");

    public static final Map<String, String> MODEL_ONLY_CONSTANTS = Map.ofEntries(
            Map.entry("InitialIssued", "모델 검사를 한도 근처에서 시작하기 위한 값. 운영에서는 0"),
            Map.entry("NoUser", "'처리 중인 사용자 없음'. Java 에서는 null"),
            Map.entry("NoRequest", "'처리 중인 요청 없음'. Java 에서는 null"),
            Map.entry("NoEvent", "'처리 중인 이벤트 없음'"),
            Map.entry("NoMessage", "'복구 중인 선점 없음'. Java 에서는 Optional.empty()"),
            Map.entry("NoGrade", "'회원이 아님'. Java 에서는 Optional.empty()"),
            Map.entry("MaxGradeChanges", "모델 크기 제한. 운영에서는 등급이 몇 번이든 바뀔 수 있다"),
            Map.entry("MaxTime", "모델 크기 제한"),
            Map.entry("MaxRequests", "모델 크기 제한. 운영에서는 클라이언트가 몇 번이든 재시도할 수 있다"),
            Map.entry("MaxRedisDataLoss", "장애 주입 범위. 운영에서는 Redis 유실이 몇 번이든 일어날 수 있다고 본다"),
            Map.entry("MaxFailures", "장애 주입 범위. 활성은 장애가 언젠가 멈춘다고 볼 때 성립한다"),
            Map.entry("MaxMessages", "모델 크기 제한"),
            Map.entry("MaxRewinds", "모델 크기 제한. 운영에서는 몇 번이든 되감을 수 있다"),
            Map.entry("MaxStateChanges", "모델 크기 제한. 운영에서는 몇 번이든 중지하고 재개할 수 있다"));

    // ---------------------------------------------------------------- 불변식 / 성질

    public static final Set<String> MEMBER_API_INVARIANTS = Set.of(
            "OnlyMembersIssued", "OnlyEligibleIssued");

    public static final Set<String> COUPON_API_INVARIANTS = Set.of(
            "RedisNoOverReserve", "RedisConsistent", "IssuedOnlyIfReserved", "TopicOnlyReserved",
            "OnlyMembersIssued", "SlotExclusive", "OneReservationPerRequest",
            "NoStrandedReservation", "PendingOnlyReserved", "ReservationsSettle",
            "OnlyEligibleIssued", "OnlyEligibleReserved", "NoFalseRejection",
            "NewReservationInPeriod", "IssuedReservedInPeriod",
            "NoReservationAfterStop", "IssuedReservedBeforeStop",
            "ExistingResultReturned", "IssuedNeverDenied", "IssuedAnswerTrue");

    public static final Set<String> COUPON_CONSUMER_INVARIANTS = Set.of(
            "NoOverIssuance", "NoDuplicateIssuance", "IssuedMonotonic", "MemberLimit", "NoDuplicateSlot",
            "OneIssuePerRequest", "QuantityMatchesCoupons", "IssueAllOrNothing", "EveryEventAccountedFor",
            "EndedIsFinal", "DuplicateMeansIssued", "EveryMessageHandled",
            "RejectedOnlyAtLimit",
            "EventHasCoupon", "CouponHasEvent", "ConsistentWhenDrained", "EveryCouponAnnounced");

    public static final Map<String, String> MODEL_ONLY_INVARIANTS = Map.of(
            "TypeOK", "Java 타입 시스템이 보장한다");

    private TlaMapping() {
    }
}
