package com.coupon.common.member;

import com.coupon.common.tla.TlaConstant;
import java.util.Collections;
import java.util.EnumSet;
import java.util.Set;

/** 회원 등급. 명세 R05 의 Grades. 회원의 등급은 member-api 가, 캠페인의 대상 등급은 coupon-consumer 가 관리한다. */
@TlaConstant("Grades")
public enum MemberGrade {

    BASIC, SILVER, GOLD, VIP;

    /** 등급 제한이 없는 캠페인의 대상. */
    public static final Set<MemberGrade> ALL = Collections.unmodifiableSet(EnumSet.allOf(MemberGrade.class));
}
