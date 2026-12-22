package com.coupon.consumer.consume;

import com.coupon.common.event.CouponIssuedEvent;
import com.coupon.common.tla.TlaAction;
import com.coupon.common.tla.TlaConstant;
import com.coupon.consumer.domain.Campaign;
import com.coupon.consumer.domain.CampaignRepository;
import com.coupon.consumer.domain.IssuedCoupon;
import com.coupon.consumer.domain.IssuedCouponRepository;
import com.coupon.consumer.domain.OutboxEntry;
import com.coupon.consumer.domain.OutboxRepository;
import java.util.OptionalInt;
import java.util.Set;
import java.util.stream.IntStream;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * 발급 한 건을 자기 트랜잭션에서 실행한다. 명세 ConsumeAndInsert 의 판정 순서와 같다.
 * <ol>
 *   <li>issued_coupon INSERT. (회원, 자리) 나 (회원, 요청 ID) 가 이미 있으면 유니크 제약 위반 -> 롤백
 *       (IdempotentConsumer, DbRequestGuard)</li>
 *   <li>campaign 조건부 UPDATE. 총 한도에 닿았으면 0행 -> 롤백 (DbLimitGuard)</li>
 *   <li>issued_event_outbox INSERT. 발급 이벤트를 남긴다. 발행은 IssuedEventRelay 가 한다 (R10)</li>
 * </ol>
 * 모두 통과해야 커밋되므로 issued_coupon 행 수와 campaign.issued 는 항상 같다(R04 의 QuantityMatchesCoupons).
 * 이 문장들을 다른 트랜잭션으로 나누거나 예외를 여기서 삼키면 이 성질이 깨진다.
 *
 * <p>그 전에 자리 번호가 1..PerMemberLimit 인지 확인한다. 명세에서는 Messages 의 타입이 보장하는 조건이며,
 * 이 조건과 유니크 제약이 합쳐져 DB 의 회원별 한도(DbMemberGuard)가 된다.
 */
@Component
public class IssuedCouponWriter {

    private final IssuedCouponRepository repository;
    private final CampaignRepository campaignRepository;
    private final OutboxRepository outbox;

    public IssuedCouponWriter(IssuedCouponRepository repository, CampaignRepository campaignRepository,
                              OutboxRepository outbox) {
        this.repository = repository;
        this.campaignRepository = campaignRepository;
        this.outbox = outbox;
    }

    /** 정상적으로 끝나면 커밋하고(명세 R04 의 CommitIssue), 예외가 나면 모든 문장을 롤백한다. */
    @TlaAction("CommitIssue")
    @TlaConstant(value = "SingleTransaction", modelValue = "TRUE")
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void insert(@TlaConstant("IssueEvents") CouponIssuedEvent event) {
        Campaign campaign = campaignRepository.findById(event.couponId())
                .filter(Campaign::isStarted)
                .orElseThrow(() -> new InvalidIssueEventException("시작한 캠페인이 없습니다: " + event));
        if (event.slot() > campaign.getPerMemberLimit()) {
            throw new InvalidIssueEventException("회원별 한도를 벗어난 자리입니다: " + event);
        }
        long issuedCouponId = insertCoupon(event);
        if (campaignRepository.incrementIfAvailable(event.couponId()) == 0) {
            throw new DbLimitReachedException(event);
        }
        // 발급 이벤트(R10). 여기서 Kafka 로 직접 보내면 롤백되거나 죽었을 때 발급 내역과 어긋난다.
        outbox.save(new OutboxEntry(issuedCouponId));
    }

    /**
     * 명세 R09 의 FreeSlots(u) 중 가장 작은 자리. 없으면 회원별 한도를 다 쓴 것이다.
     * 읽은 뒤 다른 컨슈머가 그 자리를 차지할 수 있다. 그때는 insert 의 유니크 제약이 막으므로 다시 고른다.
     */
    @TlaConstant(value = "SlotConflict", modelValue = "reassign")
    @Transactional(propagation = Propagation.REQUIRES_NEW, readOnly = true)
    public OptionalInt findFreeSlot(CouponIssuedEvent event) {
        int perMemberLimit = campaignRepository.findById(event.couponId()).orElseThrow().getPerMemberLimit();
        Set<Integer> used = repository.findUsedSlots(event.couponId(), event.userId());
        return IntStream.rangeClosed(1, perMemberLimit).filter(slot -> !used.contains(slot)).findFirst();
    }

    /** 명세 R04 의 InsertCoupon. 유니크 제약을 바로 확인하도록 flush 한다. */
    @TlaAction("InsertCoupon")
    @TlaConstant(value = "Dedup", modelValue = "constraint")
    private long insertCoupon(CouponIssuedEvent event) {
        return repository.saveAndFlush(
                new IssuedCoupon(event.couponId(), event.userId(), event.slot(), event.requestId())).getId();
    }
}
