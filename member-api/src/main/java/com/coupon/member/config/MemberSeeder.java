package com.coupon.member.config;

import com.coupon.common.member.MemberGrade;
import com.coupon.member.domain.Member;
import com.coupon.member.domain.MemberRepository;
import java.util.ArrayList;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

/** 부하 검증(scripts/verify-no-over-issuance.sh)용으로 user-1 .. user-N 회원을 만든다. */
@Component
public class MemberSeeder implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(MemberSeeder.class);
    private static final int BATCH = 1_000;

    private final MemberRepository memberRepository;
    private final int count;

    public MemberSeeder(MemberRepository memberRepository, @Value("${member.seed.count:0}") int count) {
        this.memberRepository = memberRepository;
        this.count = count;
    }

    @Override
    public void run(ApplicationArguments args) {
        if (count <= 0 || memberRepository.count() > 0) {
            return;
        }
        List<Member> batch = new ArrayList<>(BATCH);
        for (int i = 1; i <= count; i++) {
            batch.add(new Member("user-" + i, "user " + i, MemberGrade.BASIC));
            if (batch.size() == BATCH) {
                memberRepository.saveAll(batch);
                batch.clear();
            }
        }
        memberRepository.saveAll(batch);
        log.info("seeded {} members (user-1 .. user-{})", count, count);
    }
}
