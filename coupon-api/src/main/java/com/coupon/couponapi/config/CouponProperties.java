package com.coupon.couponapi.config;

import com.coupon.common.tla.TlaConstant;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * coupon-api 설정. 명세 상수 중 운영 값으로 정해지는 것들이 여기 있다.
 *
 * @param limit     명세의 Limit. 쿠폰 한 종의 총 발급 한도
 * @param memberApi member-api 호출 설정 (CheckMember)
 * @param publish   Kafka 발행 설정 (Publish*)
 * @param topic     coupon-issued 토픽 생성 설정
 */
@Validated
@ConfigurationProperties("coupon")
public record CouponProperties(
        @TlaConstant("Limit") @Positive long limit,
        @Valid @NotNull MemberApi memberApi,
        @Valid @NotNull Publish publish,
        @Valid @NotNull Topic topic) {

    public record MemberApi(@NotBlank String baseUrl, @NotNull Duration timeout) {
    }

    /**
     * @param maxAttempts 명세의 MaxPublishAttempts
     * @param ackTimeout  브로커 ack 대기 시간. 넘기면 "결과가 불확실한 실패"로 본다
     */
    public record Publish(
            @TlaConstant("MaxPublishAttempts") @Positive int maxAttempts,
            @NotNull Duration ackTimeout) {
    }

    public record Topic(@Positive int partitions, @Positive short replicas) {
    }
}
