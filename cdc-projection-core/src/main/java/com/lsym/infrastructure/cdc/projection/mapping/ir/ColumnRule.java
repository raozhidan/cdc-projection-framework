package com.lsym.infrastructure.cdc.projection.mapping.ir;

import com.lsym.infrastructure.cdc.projection.mapping.transform.FieldMapping;

import java.util.List;

/**
 * 目标列规则：一列如何由源列经转换链生成。
 *
 * <p>列规则是可选的精细控制——未声明规则的目标列按「同名直通」处理；
 * 声明了规则的列则完全按本定义生成。Loader 构建快照与 Writer 写库都以此为唯一列语义来源。</p>
 *
 * @param targetColumn   目标读表列名
 * @param sourceColumn   源列名；为空时取与目标列同名直通
 * @param sourceBinding  显式指定取值来源的源绑定表名（全名或裸名）；
 *                       为空时从主源（BASE，多源合并后）取值
 * @param transformChain 有序转换链（枚举映射、coalesce、SpEL、聚合等），可为空
 * @param nullPolicy     源值为 null 时的处理方式
 * @param precedence     多条规则命中同一目标列时的优先级，数值大者优先
 * @param writePolicy    列级写入策略：WRITE 正常写入、READ_ONLY 只算不写、
 *                       INCREMENTAL_ONLY 仅增量路径写入
 */
public record ColumnRule(
        String targetColumn,
        String sourceColumn,
        String sourceBinding,
        List<FieldMapping.TransformStep> transformChain,
        NullPolicy nullPolicy,
        int precedence,
        WritePolicy writePolicy
) {

    /** 把空转换链归一为空列表。 */
    public ColumnRule {
        transformChain = transformChain == null ? List.of() : List.copyOf(transformChain);
    }
}
