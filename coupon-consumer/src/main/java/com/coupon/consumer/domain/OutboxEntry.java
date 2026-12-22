package com.coupon.consumer.domain;

import com.coupon.common.tla.TlaVariable;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import org.springframework.data.domain.Persistable;

/**
 * 아직 발행을 확인하지 못한 발급 이벤트 (명세 R10 의 outbox). 쿠폰을 저장하는 트랜잭션에서 함께 저장한다.
 * 쿠폰의 id 만 둔다. 이벤트의 내용은 발행할 때 저장된 쿠폰에서 읽으므로 발급 내역과 다를 수 없다.
 */
@TlaVariable("outbox")
@Entity
@Table(name = "issued_event_outbox")
public class OutboxEntry implements Persistable<Long> {

    @Id
    @Column(name = "issued_coupon_id")
    private Long issuedCouponId;

    protected OutboxEntry() {
    }

    public OutboxEntry(long issuedCouponId) {
        this.issuedCouponId = issuedCouponId;
    }

    @Override
    public Long getId() {
        return issuedCouponId;
    }

    /** 고치는 일이 없으므로 save 는 늘 INSERT 다. 미리 조회하지 않게 한다. */
    @Override
    public boolean isNew() {
        return true;
    }
}
