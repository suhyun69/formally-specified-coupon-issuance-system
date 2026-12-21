package com.coupon.consumer.web;

import com.coupon.consumer.domain.IssuedCouponRepository;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/issued-coupons")
public class IssuedCouponController {

    private final IssuedCouponRepository repository;

    public IssuedCouponController(IssuedCouponRepository repository) {
        this.repository = repository;
    }

    /** 명세 변수 dbCount 관찰용. 불변식 NoOverIssuance (dbCount <= Limit) 확인에 쓴다. */
    @GetMapping("/{couponId}/count")
    public IssuedCountResponse count(@PathVariable long couponId) {
        return new IssuedCountResponse(couponId, repository.countByCouponId(couponId));
    }

    public record IssuedCountResponse(long couponId, long dbCount) {
    }
}
