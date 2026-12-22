package com.coupon.common.campaign;

/** 시작한 캠페인의 상태. 명세 R07 의 CampaignStates. ACTIVE 인 캠페인만 새로 발급한다. */
public enum CampaignState {
    /** 진행 중. */
    ACTIVE,
    /** 일시 중지. 재개할 수 있다. */
    PAUSED,
    /** 종료. 되돌릴 수 없다. */
    ENDED
}
