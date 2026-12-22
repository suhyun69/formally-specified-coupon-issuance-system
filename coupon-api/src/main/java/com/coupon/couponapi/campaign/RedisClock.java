package com.coupon.couponapi.campaign;

import com.coupon.common.tla.TlaAction;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

/** Redis 서버의 시계. 명세의 now. reserve_atomic.lua 가 TIME 으로 읽는 시계와 같다. */
@Component
public class RedisClock {

    private final StringRedisTemplate redis;

    public RedisClock(StringRedisTemplate redis) {
        this.redis = redis;
    }

    /** 명세 BeginRenew(s). 캠페인 상태를 읽기 전에 불러, 임대의 유효 시간을 이 시각부터 센다. */
    @TlaAction("BeginRenew")
    public long nowMillis() {
        Long now = redis.execute((RedisCallback<Long>) connection -> connection.serverCommands().time());
        if (now == null) {
            throw new IllegalStateException("Redis 시각을 읽지 못했습니다");
        }
        return now;
    }
}
