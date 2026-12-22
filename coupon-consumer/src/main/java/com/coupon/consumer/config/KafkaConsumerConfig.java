package com.coupon.consumer.config;

import com.coupon.common.event.CouponTopics;
import com.coupon.common.tla.TlaAction;
import com.coupon.common.tla.TlaConstant;
import com.coupon.common.tla.TlaVariable;
import com.coupon.consumer.consume.InvalidIssueEventException;
import java.time.Duration;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ContainerCustomizer;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;
import tools.jackson.core.JacksonException;

@Configuration
public class KafkaConsumerConfig {

    /**
     * 처리 중 예외가 나면 오프셋을 커밋하지 않고 같은 메시지를 다시 받는다 (명세 ConsumerCrash 와 같은 효과).
     * MaxRedelivery 번 재전달해도 실패하면 DLT 로 보내고 커밋한다 (명세 R04 의 DeadLetter). DLT 로 간 메시지는 발급되지 않으므로
     * 덜 발급될 수는 있어도 더 발급되지는 않는다.
     */
    @TlaAction("DeadLetter")
    @Bean
    public DefaultErrorHandler couponErrorHandler(
            KafkaTemplate<String, String> kafkaTemplate,
            @TlaConstant("MaxRedelivery") @Value("${coupon.consumer.max-redelivery}") long maxRedelivery,
            @Value("${coupon.consumer.redelivery-interval}") Duration interval) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate,
                (record, ex) -> new TopicPartition(CouponTopics.COUPON_ISSUED_DLT, -1));
        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer,
                new FixedBackOff(interval.toMillis(), maxRedelivery));
        // 형식이나 내용이 잘못된 메시지는 다시 받아도 소용없다.
        handler.addNotRetryableExceptions(JacksonException.class, InvalidIssueEventException.class);
        return handler;
    }

    /** 재전달을 모두 소진한 메시지를 받을 토픽. coupon-issued 토픽은 coupon-api 가 만든다. */
    @TlaVariable("deadLetters")
    @Bean
    public NewTopic couponIssuedDeadLetterTopic() {
        return TopicBuilder.name(CouponTopics.COUPON_ISSUED_DLT).partitions(1).replicas(1).build();
    }

    /** 리스너가 KafkaHeaders.DELIVERY_ATTEMPT(명세의 재전달 횟수)를 받을 수 있게 한다. */
    @Bean
    public ContainerCustomizer<String, String, ConcurrentMessageListenerContainer<String, String>> deliveryAttemptHeader() {
        return container -> container.getContainerProperties().setDeliveryAttemptHeader(true);
    }
}
