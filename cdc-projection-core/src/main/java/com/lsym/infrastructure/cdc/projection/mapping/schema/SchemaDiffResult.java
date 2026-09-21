package com.lsym.infrastructure.cdc.projection.mapping.schema;

import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

/**
 * schema 差异校验结果，承载一次内省的全部违规记录。
 *
 * @param violations 违规清单，按规则命中顺序排列
 * @author lsym
 */
public record SchemaDiffResult(List<SchemaViolation> violations) {

    /**
     * 规范化构造，冻结违规清单。
     *
     * @param violations 违规清单，可空按空清单处理
     */
    public SchemaDiffResult(List<SchemaViolation> violations) {
        this.violations = violations == null ? Collections.emptyList() : List.copyOf(violations);
    }

    /**
     * 返回零违规结果。
     *
     * @return 空结果
     */
    public static SchemaDiffResult empty() {
        return new SchemaDiffResult(Collections.emptyList());
    }

    /**
     * 是否存在致命违规（存在则 {@code diff-mode=VALIDATE} 下启动失败、刷新被拒）。
     *
     * @return true 表示存在 FATAL
     */
    public boolean hasFatal() {
        return violations.stream().anyMatch(SchemaViolation::fatalViolation);
    }

    /**
     * 格式化全部违规为多行文本。
     *
     * @return 每行一条违规的文本，无违规时返回空串
     */
    public String formatAll() {
        return violations.stream().map(SchemaViolation::format).collect(Collectors.joining("\n"));
    }
}
