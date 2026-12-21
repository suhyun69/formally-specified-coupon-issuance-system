package com.coupon.consumer.consume;

import com.coupon.common.event.CouponIssuedEvent;
import com.coupon.consumer.domain.CouponStockRepository;
import com.coupon.consumer.domain.IssuedCoupon;
import com.coupon.consumer.domain.IssuedCouponRepository;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * 발급 한 건을 자기 트랜잭션에서 실행한다. 명세 ConsumeAndInsert 의 판정 순서와 같다.
 * <ol>
 *   <li>issued_coupon INSERT. 이미 있는 회원이면 유니크 제약 위반 -> 롤백 (IdempotentConsumer)</li>
 *   <li>coupon_stock 조건부 UPDATE. 한도에 닿았으면 0행 -> 롤백 (DbLimitGuard)</li>
 * </ol>
 * 둘 다 통과해야 커밋되므로 issued_coupon 행 수와 coupon_stock.issued 는 항상 같다.
 */
@Component
public class IssuedCouponWriter {

    private final IssuedCouponRepository repository;
    private final CouponStockRepository stockRepository;

    public IssuedCouponWriter(IssuedCouponRepository repository, CouponStockRepository stockRepository) {
        this.repository = repository;
        this.stockRepository = stockRepository;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void insert(CouponIssuedEvent event) {
        repository.saveAndFlush(new IssuedCoupon(event.couponId(), event.userId()));
        if (stockRepository.incrementIfAvailable(event.couponId()) == 0) {
            throw new DbLimitReachedException(event);
        }
    }
}
