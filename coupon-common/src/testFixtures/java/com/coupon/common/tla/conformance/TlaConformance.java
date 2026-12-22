package com.coupon.common.tla.conformance;

import static org.assertj.core.api.Assertions.assertThat;

import com.coupon.common.tla.TlaAction;
import com.coupon.common.tla.TlaConstant;
import com.coupon.common.tla.TlaInvariant;
import com.coupon.common.tla.TlaVariable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.AnnotatedElement;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.springframework.core.io.Resource;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;
import org.springframework.core.type.classreading.CachingMetadataReaderFactory;
import org.springframework.core.type.classreading.MetadataReaderFactory;

/**
 * 클래스패스의 com.coupon.** 클래스에서 TLA+ 매핑 어노테이션을 모아 명세와 대조한다.
 */
public final class TlaConformance {

    private final Set<String> actions = new LinkedHashSet<>();
    private final Set<String> variables = new LinkedHashSet<>();
    private final Set<String> constants = new LinkedHashSet<>();
    private final Set<String> invariants = new LinkedHashSet<>();

    private TlaConformance() {
    }

    /** com.coupon 패키지 아래 (메인 + 테스트) 클래스를 모두 훑는다. */
    public static TlaConformance scan() {
        TlaConformance result = new TlaConformance();
        for (Class<?> type : classes("com/coupon")) {
            List<AnnotatedElement> elements = new ArrayList<>();
            elements.add(type);
            elements.addAll(Arrays.asList(type.getDeclaredFields()));
            for (Method method : type.getDeclaredMethods()) {
                elements.add(method);
                elements.addAll(Arrays.asList(method.getParameters()));
            }
            Arrays.stream(type.getDeclaredConstructors())
                    .flatMap(c -> Arrays.stream(c.getParameters()))
                    .forEach(elements::add);
            elements.forEach(result::collect);
        }
        return result;
    }

    private void collect(AnnotatedElement element) {
        TlaAction action = element.getAnnotation(TlaAction.class);
        if (action != null) {
            actions.add(action.value());
        }
        TlaVariable variable = element.getAnnotation(TlaVariable.class);
        if (variable != null) {
            variables.add(variable.value());
        }
        TlaConstant constant = element.getAnnotation(TlaConstant.class);
        if (constant != null) {
            constants.add(constant.value());
        }
        TlaInvariant invariant = element.getAnnotation(TlaInvariant.class);
        if (invariant != null) {
            invariants.addAll(Arrays.asList(invariant.value()));
        }
    }

    /**
     * 1) 코드에 붙은 이름은 모두 명세에 실제로 있는 이름이어야 하고,
     * 2) 이 모듈이 맡은 이름은 모두 코드에 붙어 있어야 한다.
     */
    public void assertConforms(TlaSpec spec, Set<String> moduleActions, Set<String> moduleVariables,
                               Set<String> moduleConstants, Set<String> moduleInvariants) {
        assertThat(spec.actions()).as("코드의 @TlaAction 이름은 명세 Next 의 액션이어야 한다").containsAll(actions);
        assertThat(spec.variables()).as("코드의 @TlaVariable 이름은 명세 VARIABLES 에 있어야 한다").containsAll(variables);
        assertThat(spec.constants()).as("코드의 @TlaConstant 이름은 명세 CONSTANTS 에 있어야 한다").containsAll(constants);
        assertThat(spec.invariants()).as("코드의 @TlaInvariant 이름은 R01_CouponIssuance.cfg 가 검사하는 성질이어야 한다")
                .containsAll(invariants);

        assertThat(actions).as("이 모듈이 구현해야 하는 액션").containsAll(moduleActions);
        assertThat(variables).as("이 모듈이 구현해야 하는 변수").containsAll(moduleVariables);
        assertThat(constants).as("이 모듈이 구현해야 하는 상수").containsAll(moduleConstants);
        assertThat(invariants).as("이 모듈이 테스트해야 하는 불변식").containsAll(moduleInvariants);
    }

    private static List<Class<?>> classes(String basePath) {
        ClassLoader loader = Thread.currentThread().getContextClassLoader();
        PathMatchingResourcePatternResolver resolver = new PathMatchingResourcePatternResolver(loader);
        MetadataReaderFactory readers = new CachingMetadataReaderFactory(resolver);
        List<Class<?>> result = new ArrayList<>();
        try {
            for (Resource resource : resolver.getResources("classpath*:" + basePath + "/**/*.class")) {
                String className = readers.getMetadataReader(resource).getClassMetadata().getClassName();
                try {
                    result.add(Class.forName(className, false, loader));
                } catch (ClassNotFoundException | LinkageError ignored) {
                    // 선택적 의존성 때문에 로드되지 않는 클래스는 건너뛴다
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return result;
    }

    /** 모든 이름이 어떤 모듈 또는 '모델 전용' 목록에 정확히 한 번 이상 배정됐는지 확인할 때 쓴다. */
    @SafeVarargs
    public static Set<String> union(Set<String>... sets) {
        Set<String> all = new LinkedHashSet<>();
        for (Set<String> set : sets) {
            all.addAll(set);
        }
        return all;
    }

}
