package com.coupon.common.tla.conformance;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * R01 ~ R10 명세(.tla)와 기준 모델(.cfg)을 읽어 상수·변수·액션·불변식 이름을 뽑고 하나로 합친다.
 * 명세끼리 이름이 같으면 뜻도 같다.
 * 코드 쪽 이름이 명세와 어긋나면 적합성 테스트가 실패하도록 하기 위한 최소한의 파서다.
 */
public final class TlaSpec {

    public static final List<String> MODULES = List.of(
            "R01_CouponIssuance", "R02_PerMemberLimit", "R03_Idempotency", "R04_Atomicity",
            "R04_5_ReservationRecovery", "R05_Eligibility", "R06_IssuePeriod",
            "R07_CampaignState", "R08_LostResponse",
            "R09_DuplicateConsumption",
            "R10_EventConsistency");

    private static final Pattern IDENT = Pattern.compile("[A-Za-z][A-Za-z0-9_]*");
    private static final Pattern DEFINITION = Pattern.compile("^([A-Za-z][A-Za-z0-9_]*)(\\([^)]*\\))?\\s*==");

    private final Set<String> constants;
    private final Set<String> variables;
    private final Set<String> definitions;
    private final Set<String> actions;
    private final Set<String> invariants;

    private TlaSpec(Set<String> constants, Set<String> variables, Set<String> definitions,
                    Set<String> actions, Set<String> invariants) {
        this.constants = Collections.unmodifiableSet(constants);
        this.variables = Collections.unmodifiableSet(variables);
        this.definitions = Collections.unmodifiableSet(definitions);
        this.actions = Collections.unmodifiableSet(actions);
        this.invariants = Collections.unmodifiableSet(invariants);
    }

    public static TlaSpec load() {
        Path dir = specDir();
        return MODULES.stream()
                .map(module -> parse(read(dir.resolve(module + ".tla")), read(dir.resolve(module + ".cfg"))))
                .reduce(TlaSpec::merge)
                .orElseThrow();
    }

    private TlaSpec merge(TlaSpec other) {
        return new TlaSpec(union(constants, other.constants), union(variables, other.variables),
                union(definitions, other.definitions), union(actions, other.actions),
                union(invariants, other.invariants));
    }

    private static Set<String> union(Set<String> a, Set<String> b) {
        Set<String> all = new LinkedHashSet<>(a);
        all.addAll(b);
        return all;
    }

    static TlaSpec parse(String tla, String cfg) {
        List<String> lines = stripBlockComments(tla).lines().toList();

        Set<String> constants = block(lines, "CONSTANTS");
        Set<String> variables = block(lines, "VARIABLES");

        Set<String> definitions = new LinkedHashSet<>();
        for (String line : lines) {
            Matcher m = DEFINITION.matcher(line);
            if (m.find()) {
                definitions.add(m.group(1));
            }
        }

        // 액션 = Next 정의 본문에 등장하는 정의 이름
        Set<String> actions = new LinkedHashSet<>();
        boolean inNext = false;
        for (String line : lines) {
            if (line.startsWith("Next ==")) {
                inNext = true;
                continue;
            }
            if (inNext && DEFINITION.matcher(line).find()) {
                break;
            }
            if (inNext) {
                Matcher m = IDENT.matcher(stripLineComment(line));
                while (m.find()) {
                    if (definitions.contains(m.group())) {
                        actions.add(m.group());
                    }
                }
            }
        }

        // 불변식/성질 = 기준 cfg 의 INVARIANTS, PROPERTIES 에 나열된 이름
        Set<String> invariants = new LinkedHashSet<>();
        boolean inSection = false;
        for (String raw : cfg.lines().toList()) {
            String line = stripLineComment(raw).trim();
            if (line.isEmpty()) {
                continue;
            }
            if (!Character.isWhitespace(raw.charAt(0))) {
                String keyword = line.split("\\s+")[0];
                inSection = keyword.equals("INVARIANT") || keyword.equals("INVARIANTS")
                        || keyword.equals("PROPERTY") || keyword.equals("PROPERTIES");
                line = line.substring(keyword.length()).trim();
            }
            if (inSection) {
                Matcher m = IDENT.matcher(line);
                while (m.find()) {
                    invariants.add(m.group());
                }
            }
        }
        return new TlaSpec(constants, variables, definitions, actions, invariants);
    }

    public Set<String> constants() {
        return constants;
    }

    public Set<String> variables() {
        return variables;
    }

    public Set<String> definitions() {
        return definitions;
    }

    /** Next 의 갈래가 되는 액션 이름들. */
    public Set<String> actions() {
        return actions;
    }

    /** 기준 모델(각 명세와 이름이 같은 .cfg)이 검사하는 불변식·시간 성질 이름들. */
    public Set<String> invariants() {
        return invariants;
    }

    private static Set<String> block(List<String> lines, String keyword) {
        Set<String> names = new LinkedHashSet<>();
        int start = lines.indexOf(keyword);
        if (start < 0) {
            throw new IllegalStateException(keyword + " 블록을 찾을 수 없습니다");
        }
        for (int i = start + 1; i < lines.size() && !lines.get(i).isBlank(); i++) {
            String line = stripLineComment(lines.get(i)).trim().replace(",", "");
            if (IDENT.matcher(line).matches()) {
                names.add(line);
            }
        }
        return names;
    }

    private static String stripLineComment(String line) {
        int idx = line.indexOf("\\*");
        return idx < 0 ? line : line.substring(0, idx);
    }

    private static String stripBlockComments(String text) {
        return text.replaceAll("(?s)\\(\\*.*?\\*\\)", "");
    }

    private static Path specDir() {
        String configured = System.getProperty("tla.spec.dir");
        if (configured != null) {
            return Path.of(configured);
        }
        Path dir = Path.of("").toAbsolutePath();
        while (dir != null) {
            Path candidate = dir.resolve("spec");
            if (Files.exists(candidate.resolve(MODULES.getFirst() + ".tla"))) {
                return candidate;
            }
            dir = dir.getParent();
        }
        throw new IllegalStateException("spec/" + MODULES.getFirst() + ".tla 를 찾을 수 없습니다");
    }

    private static String read(Path path) {
        try {
            return Files.readString(path, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
