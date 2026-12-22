package com.coupon.consumer.consume;

import com.coupon.common.event.CouponIssuedEvent;
import com.coupon.common.event.CouponTopics;
import com.coupon.common.tla.TlaAction;
import com.coupon.common.tla.TlaConstant;
import com.coupon.common.tla.TlaVariable;
import com.coupon.consumer.domain.IssuedCouponRepository;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/**
 * 명세의 coupon-consumer. topic[offset + 1] 을 꺼내 DB 에 넣고(ConsumeAndInsert) 오프셋을 커밋한다(CommitOffset).
 * 두 단계 사이에 죽으면 Kafka 가 같은 메시지를 다시 주고(ConsumerCrash), 유니크 제약이 중복 INSERT 를 막는다.
 */
@TlaConstant("Consumers")
@Component
public class CouponIssuedConsumer {

    private static final Logger log = LoggerFactory.getLogger(CouponIssuedConsumer.class);

    private final IssuedCouponWriter writer;
    private final IssuedCouponRepository repository;
    private final JsonMapper jsonMapper;

    public CouponIssuedConsumer(IssuedCouponWriter writer, IssuedCouponRepository repository,
                                JsonMapper jsonMapper) {
        this.writer = writer;
        this.repository = repository;
        this.jsonMapper = jsonMapper;
    }

    @KafkaListener(topics = CouponTopics.COUPON_ISSUED, groupId = "${spring.kafka.consumer.group-id}")
    public void onMessage(@TlaVariable("topic") ConsumerRecord<String, String> record,
                          @TlaVariable("offset") Acknowledgment ack,
                          @TlaVariable("redeliveries")
                          @Header(name = KafkaHeaders.DELIVERY_ATTEMPT, required = false) Integer deliveryAttempt) {
        CouponIssuedEvent event = jsonMapper.readValue(record.value(), CouponIssuedEvent.class);
        if (deliveryAttempt != null && deliveryAttempt > 1) {
            log.info("재전달된 메시지 처리: offset={} attempt={} event={}", record.offset(), deliveryAttempt, event);
        }
        consumeAndInsert(event);
        commitOffset(ack);
    }

    /**
     * 명세 ConsumeAndInsert.
     * IdempotentConsumer = TRUE 이므로 이미 발급된 자리나 이미 처리한 요청이면 무시하고,
     * DbLimitGuard = TRUE 이므로 DB 한도에 닿았으면 발급하지 않는다.
     */
    @TlaAction("ConsumeAndInsert")
    public InsertResult consumeAndInsert(CouponIssuedEvent event) {
        try {
            writer.insert(event);
            return InsertResult.INSERTED;
        } catch (DbLimitReachedException e) {
            // Redis 만으로는 여기까지 올 수 없다. Redis 유실 같은 사고가 있었다는 뜻이다.
            log.error("DB 한도에 닿아 발급을 거절했습니다. Redis 와 DB 의 발급 수가 어긋났습니다: {}", event);
            return InsertResult.REJECTED_BY_DB_LIMIT;
        } catch (DataIntegrityViolationException e) {
            if (repository.existsByCouponIdAndMemberIdAndSlot(event.couponId(), event.userId(), event.slot())
                    || repository.existsByCouponIdAndMemberIdAndRequestId(
                            event.couponId(), event.userId(), event.requestId())) {
                log.info("이미 발급된 자리이거나 이미 처리한 요청이라 무시합니다: {}", event);
                return InsertResult.DUPLICATE_IGNORED;
            }
            throw e;
        }
    }

    /** 명세 CommitOffset: offset' = offset + 1. */
    @TlaAction("CommitOffset")
    void commitOffset(@TlaVariable("offset") Acknowledgment ack) {
        ack.acknowledge();
    }
}
