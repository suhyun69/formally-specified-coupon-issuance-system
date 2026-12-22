package com.coupon.consumer.outbox;

import com.coupon.common.event.CouponTopics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration
@EnableScheduling
public class OutboxConfig {

    @Bean
    public NewTopic couponIssueConfirmedTopic() {
        return TopicBuilder.name(CouponTopics.COUPON_ISSUE_CONFIRMED).partitions(3).replicas(1).build();
    }
}
