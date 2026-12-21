package com.coupon.couponapi.config;

import com.coupon.common.event.CouponTopics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic couponIssuedTopic(CouponProperties properties) {
        return TopicBuilder.name(CouponTopics.COUPON_ISSUED)
                .partitions(properties.topic().partitions())
                .replicas(properties.topic().replicas())
                .build();
    }
}
