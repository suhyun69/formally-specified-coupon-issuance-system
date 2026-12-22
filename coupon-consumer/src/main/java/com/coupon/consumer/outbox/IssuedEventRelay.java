package com.coupon.consumer.outbox;

import com.coupon.common.event.CouponIssueConfirmedEvent;
import com.coupon.common.event.CouponTopics;
import com.coupon.common.tla.TlaAction;
import com.coupon.common.tla.TlaConstant;
import com.coupon.consumer.domain.IssuedCoupon;
import com.coupon.consumer.domain.IssuedCouponRepository;
import com.coupon.consumer.domain.OutboxEntry;
import com.coupon.consumer.domain.OutboxRepository;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.Limit;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

/**
 * outbox 에 남은 발급 이벤트를 발행한다 (명세 R10 의 릴레이).
 *
 * <pre>
 * ReadOutbox -> SendEvent -> RemoveSent
 *            -> (실패, 종료) outbox 에 그대로 남아 다음 번에 다시 보낸다
 * </pre>
 *
 * Kafka 의 ack 를 받은 이벤트만 지운다. 지우기 전에 죽으면 같은 이벤트가 다시 나갈 수 있고, eventId 는 같다.
 * 인스턴스마다 돌고, 여러 인스턴스가 함께 돌아도 안전하다.
 */
@Component
@TlaConstant("Relays")
public class IssuedEventRelay {

    private static final Logger log = LoggerFactory.getLogger(IssuedEventRelay.class);

    private final OutboxRepository outbox;
    private final IssuedCouponRepository coupons;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final JsonMapper jsonMapper;
    private final TransactionTemplate transaction;
    private final int batchSize;
    private final Duration ackTimeout;

    public IssuedEventRelay(OutboxRepository outbox, IssuedCouponRepository coupons,
                            KafkaTemplate<String, String> kafkaTemplate, JsonMapper jsonMapper,
                            TransactionTemplate transaction,
                            @Value("${coupon.outbox.batch-size}") int batchSize,
                            @Value("${coupon.outbox.ack-timeout}") Duration ackTimeout) {
        this.outbox = outbox;
        this.coupons = coupons;
        this.kafkaTemplate = kafkaTemplate;
        this.jsonMapper = jsonMapper;
        this.transaction = transaction;
        this.batchSize = batchSize;
        this.ackTimeout = ackTimeout;
    }

    @TlaConstant(value = "EventSource", modelValue = "outbox")
    @Scheduled(fixedDelayString = "${coupon.outbox.interval}")
    public void relay() {
        try {
            // 한 묶음을 모두 보냈으면 더 남았을 수 있으므로 이어서 보낸다.
            while (Boolean.TRUE.equals(transaction.execute(status -> relayBatch()))) {
                log.debug("발급 이벤트 {}건을 발행했습니다", batchSize);
            }
        } catch (RuntimeException e) {
            // outbox 에 남아 있으므로 다음 번에 다시 보낸다.
            log.warn("발급 이벤트를 발행하지 못했습니다. 다음 번에 다시 합니다", e);
        }
    }

    /** @return 묶음이 가득 찼고 모두 발행했으면 true */
    @TlaAction("ReadOutbox")
    private boolean relayBatch() {
        List<Long> ids = outbox.lockNext(Limit.of(batchSize)).stream().map(OutboxEntry::getId).toList();
        if (ids.isEmpty()) {
            return false;
        }
        List<Long> sent = sendEvents(coupons.findAllById(ids));
        if (!sent.isEmpty()) {
            removeSent(sent);
        }
        if (sent.size() < ids.size()) {
            log.warn("발급 이벤트 {}건 중 {}건의 발행을 확인하지 못했습니다. 다음 번에 다시 보냅니다",
                    ids.size(), ids.size() - sent.size());
            return false;
        }
        return ids.size() == batchSize;
    }

    /** 명세 SendEvent. @return ack 를 받은 이벤트의 쿠폰 id */
    @TlaAction("SendEvent")
    private List<Long> sendEvents(List<IssuedCoupon> issued) {
        Map<Long, CompletableFuture<?>> sending = new LinkedHashMap<>();
        for (IssuedCoupon coupon : issued) {
            CouponIssueConfirmedEvent event = new CouponIssueConfirmedEvent(coupon.getId(), coupon.getCouponId(),
                    coupon.getMemberId(), coupon.getSlot(), coupon.getRequestId(), coupon.getIssuedAt());
            try {
                sending.put(coupon.getId(), kafkaTemplate.send(CouponTopics.COUPON_ISSUE_CONFIRMED,
                        event.partitionKey(), jsonMapper.writeValueAsString(event)));
            } catch (RuntimeException e) {
                // 브로커에 닿지 못했다. 나머지도 기다리기만 할 테니 이미 보낸 것만 확인한다.
                log.warn("Kafka 에 발급 이벤트를 보내지 못했습니다", e);
                break;
            }
        }
        return acknowledged(sending);
    }

    private List<Long> acknowledged(Map<Long, CompletableFuture<?>> sending) {
        long deadline = System.nanoTime() + ackTimeout.toNanos();
        List<Long> sent = new ArrayList<>();
        for (Map.Entry<Long, CompletableFuture<?>> entry : sending.entrySet()) {
            try {
                entry.getValue().get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                sent.add(entry.getKey());
            } catch (ExecutionException | TimeoutException e) {
                log.debug("발급 이벤트 {}의 ack 를 받지 못했습니다", entry.getKey(), e);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return sent;
            }
        }
        return sent;
    }

    /** 명세 RemoveSent. 반드시 ack 를 받은 뒤에 지운다. 먼저 지우면 발행에 실패했을 때 이벤트가 사라진다. */
    @TlaAction("RemoveSent")
    @TlaConstant(value = "RemoveAfterAck", modelValue = "TRUE")
    private void removeSent(List<Long> ids) {
        outbox.deleteByIds(ids);
    }
}
