package com.coupon.consumer.consume;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.coupon.common.event.CouponIssuedEvent;
import com.coupon.common.tla.TlaInvariant;
import com.coupon.consumer.domain.IssuedCouponRepository;
import java.util.OptionalInt;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.support.Acknowledgment;
import tools.jackson.databind.json.JsonMapper;

class ConsumeAndInsertTest {

    private final IssuedCouponWriter writer = mock(IssuedCouponWriter.class);
    private final IssuedCouponRepository repository = mock(IssuedCouponRepository.class);
    private final CouponIssuedConsumer consumer =
            new CouponIssuedConsumer(writer, repository, JsonMapper.builder().build());
    private final CouponIssuedEvent event = new CouponIssuedEvent(1L, "u1", 1, "r1");

    @Test
    void 새_회원이면_INSERT_한다() {
        assertThat(consumer.consumeAndInsert(event)).isEqualTo(InsertResult.INSERTED);
        verify(writer).insert(event);
    }

    @Test
    @TlaInvariant("NoOverIssuance")
    void DB_한도에_닿으면_발급하지_않는다() {
        doThrow(new DbLimitReachedException(event)).when(writer).insert(event);

        assertThat(consumer.consumeAndInsert(event)).isEqualTo(InsertResult.REJECTED_BY_DB_LIMIT);
    }

    @Test
    @TlaInvariant({"RejectedOnlyAtLimit", "DuplicateMeansIssued"})
    void 자리만_같고_요청이_다르면_빈_자리에_넣는다() {
        doThrow(new DataIntegrityViolationException("dup")).when(writer).insert(event);
        when(repository.existsByCouponIdAndMemberIdAndSlot(1L, "u1", 1)).thenReturn(true);
        when(writer.findFreeSlot(event)).thenReturn(OptionalInt.of(2));

        assertThat(consumer.consumeAndInsert(event)).isEqualTo(InsertResult.INSERTED);
        verify(writer).insert(new CouponIssuedEvent(1L, "u1", 2, "r1"));
    }

    @Test
    @TlaInvariant("RejectedOnlyAtLimit")
    void 고른_빈_자리를_다른_컨슈머가_먼저_차지하면_다시_고른다() {
        CouponIssuedEvent second = new CouponIssuedEvent(1L, "u1", 2, "r1");
        doThrow(new DataIntegrityViolationException("dup")).when(writer).insert(event);
        doThrow(new DataIntegrityViolationException("dup")).when(writer).insert(second);
        when(repository.existsByCouponIdAndMemberIdAndSlot(1L, "u1", 1)).thenReturn(true);
        when(repository.existsByCouponIdAndMemberIdAndSlot(1L, "u1", 2)).thenReturn(true);
        when(writer.findFreeSlot(event)).thenReturn(OptionalInt.of(2), OptionalInt.of(3));

        assertThat(consumer.consumeAndInsert(event)).isEqualTo(InsertResult.INSERTED);
        verify(writer).insert(new CouponIssuedEvent(1L, "u1", 3, "r1"));
    }

    @Test
    @TlaInvariant({"DuplicateMeansIssued", "MemberLimit"})
    void 자리가_겹치고_빈_자리도_없으면_중복이_아니라_회원별_한도로_거절한다() {
        doThrow(new DataIntegrityViolationException("dup")).when(writer).insert(event);
        when(repository.existsByCouponIdAndMemberIdAndSlot(1L, "u1", 1)).thenReturn(true);
        when(writer.findFreeSlot(event)).thenReturn(OptionalInt.empty());

        assertThat(consumer.consumeAndInsert(event)).isEqualTo(InsertResult.REJECTED_BY_MEMBER_LIMIT);
    }

    @Test
    @TlaInvariant({"OneIssuePerRequest", "NoDuplicateIssuance"})
    void 자리가_달라도_이미_처리한_요청이면_무시한다() {
        doThrow(new DataIntegrityViolationException("dup")).when(writer).insert(event);
        when(repository.existsByCouponIdAndMemberIdAndRequestId(1L, "u1", "r1")).thenReturn(true);

        assertThat(consumer.consumeAndInsert(event)).isEqualTo(InsertResult.DUPLICATE_IGNORED);
    }

    @Test
    void 다른_무결성_오류는_삼키지_않고_재전달되게_한다() {
        doThrow(new DataIntegrityViolationException("other")).when(writer).insert(event);
        when(repository.existsByCouponIdAndMemberIdAndSlot(1L, "u1", 1)).thenReturn(false);

        assertThatThrownBy(() -> consumer.consumeAndInsert(event)).isInstanceOf(DataIntegrityViolationException.class);
    }

    @Test
    void INSERT_가_끝난_뒤에만_커밋한다() {
        Acknowledgment ack = mock(Acknowledgment.class);
        consumer.onMessage(new org.apache.kafka.clients.consumer.ConsumerRecord<>("coupon-issued", 0, 0L, "1",
                "{\"couponId\":1,\"userId\":\"u1\",\"slot\":1,\"requestId\":\"r1\"}"), ack, 1);

        org.mockito.InOrder order = org.mockito.Mockito.inOrder(writer, ack);
        order.verify(writer).insert(event);
        order.verify(ack).acknowledge();
    }
}
