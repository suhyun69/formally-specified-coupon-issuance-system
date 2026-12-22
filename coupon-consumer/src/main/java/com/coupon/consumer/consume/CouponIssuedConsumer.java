package com.coupon.consumer.consume;

import com.coupon.common.event.CouponIssuedEvent;
import com.coupon.common.event.CouponTopics;
import com.coupon.common.tla.TlaAction;
import com.coupon.common.tla.TlaConstant;
import com.coupon.common.tla.TlaVariable;
import com.coupon.consumer.domain.IssuedCouponRepository;
import java.util.OptionalInt;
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
 * 재발행, 리밸런스 중의 동시 처리, 오프셋 되감기로 같은 이벤트를 몇 번 받아도 결과는 같다 (R09).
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

    /** 명세 R09 의 ReceiveMessage(c). */
    @TlaAction("ReceiveMessage")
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
     * IdempotentConsumer = TRUE 이므로 이미 처리한 요청이면 무시하고,
     * 자리만 겹치면 회원의 빈 자리에 넣고(R09 의 SlotConflict = "reassign"),
     * DbLimitGuard = TRUE 이므로 DB 한도에 닿았으면 발급하지 않는다.
     */
    @TlaAction("ConsumeAndInsert")
    @TlaConstant(value = "DuplicateBy", modelValue = "request")
    public InsertResult consumeAndInsert(CouponIssuedEvent event) {
        CouponIssuedEvent row = event;
        // 자리가 겹칠 때마다 다른 자리를 고른다. 발급 기록은 지워지지 않아 빈 자리가 줄기만 하므로 반드시 끝난다.
        while (true) {
            try {
                writer.insert(row);
                if (row != event) {
                    log.warn("다른 요청이 차지한 자리라 빈 자리 {} 에 발급했습니다. Redis 가 선점 기록을 잃었습니다: {}",
                            row.slot(), event);
                }
                return InsertResult.INSERTED;
            } catch (DbLimitReachedException e) {
                // Redis 만으로는 여기까지 올 수 없다. Redis 유실 같은 사고가 있었다는 뜻이다.
                log.error("DB 한도에 닿아 발급을 거절했습니다. Redis 와 DB 의 발급 수가 어긋났습니다: {}", event);
                return InsertResult.REJECTED_BY_DB_LIMIT;
            } catch (DataIntegrityViolationException e) {
                // 중복은 요청 ID 로만 판단한다. 유니크 제약을 어긴 INSERT 는 이미 롤백됐다.
                if (repository.existsByCouponIdAndMemberIdAndRequestId(
                        event.couponId(), event.userId(), event.requestId())) {
                    log.info("이미 처리한 요청이라 무시합니다: {}", event);
                    return InsertResult.DUPLICATE_IGNORED;
                }
                if (!repository.existsByCouponIdAndMemberIdAndSlot(event.couponId(), event.userId(), row.slot())) {
                    throw e;
                }
                OptionalInt freeSlot = writer.findFreeSlot(event);
                if (freeSlot.isEmpty()) {
                    log.error("회원별 한도에 닿아 발급을 거절했습니다. Redis 가 선점 기록을 잃었습니다: {}", event);
                    return InsertResult.REJECTED_BY_MEMBER_LIMIT;
                }
                row = new CouponIssuedEvent(event.couponId(), event.userId(), freeSlot.getAsInt(), event.requestId());
            }
        }
    }

    /** 명세 CommitOffset: offset' = offset + 1. 반드시 처리한 뒤에 부른다. 먼저 커밋하면 도중에 죽었을 때 발급이 사라진다. */
    @TlaConstant(value = "CommitAfterProcess", modelValue = "TRUE")
    @TlaAction("CommitOffset")
    void commitOffset(@TlaVariable("offset") Acknowledgment ack) {
        ack.acknowledge();
    }
}
