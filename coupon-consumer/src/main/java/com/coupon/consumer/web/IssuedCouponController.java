package com.coupon.consumer.web;

import com.coupon.consumer.domain.CouponStock;
import com.coupon.consumer.domain.CouponStockRepository;
import com.coupon.consumer.domain.IssuedCouponRepository;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/issued-coupons")
public class IssuedCouponController {

    private final IssuedCouponRepository repository;
    private final CouponStockRepository stockRepository;

    public IssuedCouponController(IssuedCouponRepository repository, CouponStockRepository stockRepository) {
        this.repository = repository;
        this.stockRepository = stockRepository;
    }

    /**
     * 명세 변수 dbCount 관찰용. 불변식 NoOverIssuance (dbCount <= Limit) 확인에 쓴다.
     * dbLimit, stockIssued 는 아직 이벤트가 없어 coupon_stock 행이 없으면 null 이다.
     */
    @GetMapping("/{couponId}/count")
    public IssuedCountResponse count(@PathVariable long couponId) {
        CouponStock stock = stockRepository.findById(couponId).orElse(null);
        return new IssuedCountResponse(couponId, repository.countByCouponId(couponId),
                stock == null ? null : stock.getIssueLimit(),
                stock == null ? null : stock.getIssued());
    }

    public record IssuedCountResponse(long couponId, long dbCount, Long dbLimit, Long stockIssued) {
    }
}
