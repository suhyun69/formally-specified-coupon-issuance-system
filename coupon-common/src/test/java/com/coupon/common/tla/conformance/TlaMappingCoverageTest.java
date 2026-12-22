package com.coupon.common.tla.conformance;

import static com.coupon.common.tla.conformance.TlaConformance.union;
import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/**
 * 대응표(TlaMapping)가 명세의 모든 이름을 빠짐없이, 명세에 없는 이름 없이 덮는지 확인한다.
 * 명세에 액션·변수·상수·불변식이 추가되면 이 테스트가 실패해 코드 반영을 강제한다.
 */
class TlaMappingCoverageTest {

    private final TlaSpec spec = TlaSpec.load();

    @Test
    void 모든_액션이_구현되거나_모델_전용으로_분류된다() {
        assertThat(union(TlaMapping.MEMBER_API_ACTIONS, TlaMapping.COUPON_API_ACTIONS,
                TlaMapping.COUPON_CONSUMER_ACTIONS, TlaMapping.MODEL_ONLY_ACTIONS.keySet()))
                .containsExactlyInAnyOrderElementsOf(spec.actions());
    }

    @Test
    void 모든_변수가_구현되거나_모델_전용으로_분류된다() {
        assertThat(union(TlaMapping.COMMON_VARIABLES, TlaMapping.MEMBER_API_VARIABLES, TlaMapping.COUPON_API_VARIABLES,
                TlaMapping.COUPON_CONSUMER_VARIABLES, TlaMapping.MODEL_ONLY_VARIABLES.keySet()))
                .containsExactlyInAnyOrderElementsOf(spec.variables());
    }

    @Test
    void 모든_상수가_구현되거나_모델_전용으로_분류된다() {
        assertThat(union(TlaMapping.MEMBER_API_CONSTANTS, TlaMapping.COUPON_API_CONSTANTS,
                TlaMapping.COUPON_CONSUMER_CONSTANTS, TlaMapping.MODEL_ONLY_CONSTANTS.keySet()))
                .containsExactlyInAnyOrderElementsOf(spec.constants());
    }

    @Test
    void 모든_불변식이_테스트되거나_모델_전용으로_분류된다() {
        assertThat(union(TlaMapping.MEMBER_API_INVARIANTS, TlaMapping.COUPON_API_INVARIANTS,
                TlaMapping.COUPON_CONSUMER_INVARIANTS, TlaMapping.MODEL_ONLY_INVARIANTS.keySet()))
                .containsExactlyInAnyOrderElementsOf(spec.invariants());
    }

    @Test
    void 파서가_명세의_핵심_이름을_읽는다() {
        assertThat(spec.constants()).contains("Limit", "PerMemberLimit", "DbMemberGuard", "ReplayByRequestId");
        assertThat(spec.variables()).contains("redisCount", "dbCount", "publishAttempts");
        assertThat(spec.actions()).contains("ReserveAtomic", "ConsumeAndInsert").doesNotContain("Finish", "Init");
        assertThat(spec.invariants()).contains("NoOverIssuance", "IssuedMonotonic", "MemberLimit", "SlotExclusive",
                "OneIssuePerRequest", "QuantityMatchesCoupons");
    }
}
