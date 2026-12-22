package com.coupon.couponapi.publish;

import static org.assertj.core.api.Assertions.assertThat;

import org.apache.kafka.common.errors.ClusterAuthorizationException;
import org.apache.kafka.common.errors.NetworkException;
import org.apache.kafka.common.errors.NotLeaderOrFollowerException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SaslAuthenticationException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.KafkaException;

/** 확실한 실패와 불확실한 실패의 경계. 모르면 불확실(보상하지 않음)이어야 안전하다. */
class CouponEventPublisherClassifyTest {

    @Test
    void 브로커에_기록되지_않았음이_확실한_예외() {
        assertThat(CouponEventPublisher.classify(new SerializationException("x")))
                .isEqualTo(PublishOutcome.DEFINITE_FAILURE);
        assertThat(CouponEventPublisher.classify(new RecordTooLargeException("x")))
                .isEqualTo(PublishOutcome.DEFINITE_FAILURE);
        assertThat(CouponEventPublisher.classify(new KafkaException("wrapped", new SerializationException("x"))))
                .isEqualTo(PublishOutcome.DEFINITE_FAILURE);
    }

    @Test
    void 결과를_알_수_없는_예외() {
        assertThat(CouponEventPublisher.classify(new TimeoutException("x")))
                .isEqualTo(PublishOutcome.AMBIGUOUS_FAILURE);
        assertThat(CouponEventPublisher.classify(new NetworkException("x")))
                .isEqualTo(PublishOutcome.AMBIGUOUS_FAILURE);
        assertThat(CouponEventPublisher.classify(new NotLeaderOrFollowerException("x")))
                .isEqualTo(PublishOutcome.AMBIGUOUS_FAILURE);
        assertThat(CouponEventPublisher.classify(new IllegalStateException("unknown")))
                .isEqualTo(PublishOutcome.AMBIGUOUS_FAILURE);
        assertThat(CouponEventPublisher.classify(null))
                .isEqualTo(PublishOutcome.AMBIGUOUS_FAILURE);
    }

    /** 첫 전송은 기록되고 응답만 유실된 뒤, 프로듀서 내부 재시도가 권한·인증 오류로 끝날 수 있다. */
    @Test
    void 권한과_인증_오류는_앞선_전송이_기록됐을_수_있어_불확실하다() {
        assertThat(CouponEventPublisher.classify(new TopicAuthorizationException("x")))
                .isEqualTo(PublishOutcome.AMBIGUOUS_FAILURE);
        assertThat(CouponEventPublisher.classify(new ClusterAuthorizationException("x")))
                .isEqualTo(PublishOutcome.AMBIGUOUS_FAILURE);
        assertThat(CouponEventPublisher.classify(new SaslAuthenticationException("x")))
                .isEqualTo(PublishOutcome.AMBIGUOUS_FAILURE);
        assertThat(CouponEventPublisher.classify(new KafkaException("wrapped", new TopicAuthorizationException("x"))))
                .isEqualTo(PublishOutcome.AMBIGUOUS_FAILURE);
    }
}
