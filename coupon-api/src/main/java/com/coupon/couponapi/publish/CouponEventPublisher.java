package com.coupon.couponapi.publish;

import com.coupon.common.event.CouponIssuedEvent;
import com.coupon.common.event.CouponTopics;
import com.coupon.common.tla.TlaAction;
import com.coupon.common.tla.TlaConstant;
import com.coupon.common.tla.TlaVariable;
import com.coupon.couponapi.config.CouponProperties;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/**
 * coupon-issued 토픽 발행. 실패를 "확실한 실패"와 "결과가 불확실한 실패"로 나눈다.
 * 확실하지 않으면 불확실로 본다. 불확실한 실패를 보상하면 초과 발급이 생긴다는 것을
 * R01_CouponIssuance_CompensateOnAmbiguous.cfg 가 반례로 보여 준다.
 */
@Component
@TlaConstant(value = "CompensateOnAmbiguousFailure", modelValue = "FALSE")
public class CouponEventPublisher {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final JsonMapper jsonMapper;
    private final Duration ackTimeout;

    public CouponEventPublisher(KafkaTemplate<String, String> kafkaTemplate, JsonMapper jsonMapper,
                                CouponProperties properties) {
        this.kafkaTemplate = kafkaTemplate;
        this.jsonMapper = jsonMapper;
        this.ackTimeout = properties.publish().ackTimeout();
    }

    /** 명세 Publish(s) 시도: 성공하면 topic' = Append(topic, Message(s)). */
    @TlaAction("Publish")
    public PublishOutcome publish(@TlaVariable("topic") CouponIssuedEvent event) {
        String payload;
        try {
            payload = jsonMapper.writeValueAsString(event);
        } catch (JacksonException e) {
            return PublishOutcome.DEFINITE_FAILURE; // 보내기 전 실패
        }

        CompletableFuture<SendResult<String, String>> future;
        try {
            future = kafkaTemplate.send(CouponTopics.COUPON_ISSUED, event.partitionKey(), payload);
        } catch (RuntimeException e) {
            return classify(e);
        }

        try {
            future.get(ackTimeout.toMillis(), TimeUnit.MILLISECONDS);
            return PublishOutcome.ACKED;
        } catch (TimeoutException e) {
            return PublishOutcome.AMBIGUOUS_FAILURE;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return PublishOutcome.AMBIGUOUS_FAILURE;
        } catch (ExecutionException e) {
            return classify(e.getCause());
        }
    }

    /**
     * 브로커에 기록되지 않았음이 확실한 예외만 DEFINITE_FAILURE 로 본다.
     * <ul>
     *   <li>SerializationException: 직렬화 실패. 보내지 않았다</li>
     *   <li>RecordTooLargeException: 클라이언트 또는 브로커가 크기 때문에 거절</li>
     *   <li>InvalidTopicException: 잘못된 토픽. 브로커가 거절</li>
     *   <li>AuthorizationException, AuthenticationException: 권한/인증 거절</li>
     * </ul>
     * 그 밖의 모든 예외(타임아웃, 연결 끊김, 알 수 없는 오류)는 AMBIGUOUS_FAILURE 다.
     */
    public static PublishOutcome classify(Throwable error) {
        for (Throwable t = error; t != null; t = t.getCause()) {
            if (t instanceof SerializationException
                    || t instanceof RecordTooLargeException
                    || t instanceof InvalidTopicException
                    || t instanceof AuthorizationException
                    || t instanceof AuthenticationException) {
                return PublishOutcome.DEFINITE_FAILURE;
            }
            if (t.getCause() == t) {
                break;
            }
        }
        return PublishOutcome.AMBIGUOUS_FAILURE;
    }
}
