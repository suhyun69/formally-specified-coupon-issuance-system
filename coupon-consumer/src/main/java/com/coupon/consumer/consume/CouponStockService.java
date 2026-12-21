package com.coupon.consumer.consume;

import com.coupon.common.tla.TlaConstant;
import com.coupon.consumer.domain.CouponStock;
import com.coupon.consumer.domain.CouponStockRepository;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/** 쿠폰별 coupon_stock 행을 처음 한 번 만든다. 여러 컨슈머가 동시에 만들어도 한 행만 남는다. */
@Component
public class CouponStockService {

    private final CouponStockRepository repository;
    private final TransactionTemplate newTransaction;
    private final long limit;
    private final Set<Long> known = ConcurrentHashMap.newKeySet();

    public CouponStockService(CouponStockRepository repository, PlatformTransactionManager transactionManager,
                              @TlaConstant("Limit") @Value("${coupon.limit}") long limit) {
        this.repository = repository;
        this.newTransaction = new TransactionTemplate(transactionManager);
        this.newTransaction.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.limit = limit;
    }

    public void ensureStock(long couponId) {
        if (known.contains(couponId)) {
            return;
        }
        try {
            newTransaction.executeWithoutResult(status -> {
                if (!repository.existsById(couponId)) {
                    repository.saveAndFlush(new CouponStock(couponId, limit));
                }
            });
        } catch (DataIntegrityViolationException alreadyCreated) {
            // 다른 컨슈머가 먼저 만들었다
        }
        known.add(couponId);
    }
}
