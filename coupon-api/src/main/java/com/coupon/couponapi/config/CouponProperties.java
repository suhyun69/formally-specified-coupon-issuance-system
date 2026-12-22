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
 * 총 한도와 회원별 한도는 설정이 아니라 캠페인마다 정한다 (CampaignClient).
 *
 * @param campaignApi 캠페인 조회 설정 (coupon-consumer)
 * @param memberApi   member-api 호출 설정 (CheckMember)
 * @param publish     Kafka 발행 설정 (Publish*)
 * @param topic       coupon-issued 토픽 생성 설정
 * @param recovery    Redis 에만 남은 선점의 복구 설정 (R04.5)
 */
@Validated
@ConfigurationProperties("coupon")
public record CouponProperties(
        @Valid @NotNull CampaignApi campaignApi,
        @Valid @NotNull MemberApi memberApi,
        @Valid @NotNull Publish publish,
        @Valid @NotNull Topic topic,
        @Valid @NotNull Recovery recovery) {

    public record CampaignApi(@NotBlank String baseUrl, @NotNull Duration timeout) {
    }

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

    /**
     * @param interval 복구 작업 간격
     * @param minAge   선점한 지 이만큼 지난 것만 복구한다. 처리 중인 요청을 건드리지 않도록
     *                 publish.maxAttempts * publish.ackTimeout 보다 길게 둔다. 짧아도 안전하지만 중복 발행이 는다
     */
    public record Recovery(@NotNull Duration interval, @NotNull Duration minAge) {
    }
}
