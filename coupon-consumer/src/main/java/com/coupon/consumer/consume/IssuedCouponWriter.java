package com.coupon.consumer.consume;

import com.coupon.common.event.CouponIssuedEvent;
import com.coupon.consumer.domain.Campaign;
import com.coupon.consumer.domain.CampaignRepository;
import com.coupon.consumer.domain.IssuedCoupon;
import com.coupon.consumer.domain.IssuedCouponRepository;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * 발급 한 건을 자기 트랜잭션에서 실행한다. 명세 ConsumeAndInsert 의 판정 순서와 같다.
 * <ol>
 *   <li>issued_coupon INSERT. (회원, 자리) 나 (회원, 요청 ID) 가 이미 있으면 유니크 제약 위반 -> 롤백
 *       (IdempotentConsumer, DbRequestGuard)</li>
 *   <li>campaign 조건부 UPDATE. 총 한도에 닿았으면 0행 -> 롤백 (DbLimitGuard)</li>
 * </ol>
 * 둘 다 통과해야 커밋되므로 issued_coupon 행 수와 campaign.issued 는 항상 같다.
 *
 * <p>그 전에 자리 번호가 1..PerMemberLimit 인지 확인한다. 명세에서는 Messages 의 타입이 보장하는 조건이며,
 * 이 조건과 유니크 제약이 합쳐져 DB 의 회원별 한도(DbMemberGuard)가 된다.
 */
@Component
public class IssuedCouponWriter {

    private final IssuedCouponRepository repository;
    private final CampaignRepository campaignRepository;

    public IssuedCouponWriter(IssuedCouponRepository repository, CampaignRepository campaignRepository) {
        this.repository = repository;
        this.campaignRepository = campaignRepository;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void insert(CouponIssuedEvent event) {
        Campaign campaign = campaignRepository.findById(event.couponId())
                .filter(Campaign::isStarted)
                .orElseThrow(() -> new InvalidIssueEventException("시작한 캠페인이 없습니다: " + event));
        if (event.slot() > campaign.getPerMemberLimit()) {
            throw new InvalidIssueEventException("회원별 한도를 벗어난 자리입니다: " + event);
        }
        repository.saveAndFlush(new IssuedCoupon(event.couponId(), event.userId(), event.slot(), event.requestId()));
        if (campaignRepository.incrementIfAvailable(event.couponId()) == 0) {
            throw new DbLimitReachedException(event);
        }
    }
}
