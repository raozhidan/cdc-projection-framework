package com.lsym.infrastructure.cdc.projection.mapping;

/**
 * 投影实现模式。
 *
 * <p>决定投影的快照回读与读表写入由框架按配置合成，还是由消费方手写 SPI 承担。
 * 默认 {@link #CUSTOM}，保证未声明映射配置的既有消费方行为完全不变。</p>
 *
 * @author lsym
 */
public enum ProjectionMode {

    /**
     * 通用模式：由配置 + DDL 内省合成快照回读与读表写入实现（单源表 → 单读表）
     */
    GENERIC,

    /**
     * 聚合通用模式：头表 + 行表 + 派生字段，由配置驱动多表联合投影
     */
    AGGREGATE_GENERIC,

    /**
     * 镜像模式：Binlog afterImage 直接写读表，不回读源库。
     * 适用于 1:1 镜像投影（无跨表 join、无汇总字段）。
     * 一致性保障弱于 REBUILD，由对账兜底。
     */
    MIRROR,

    /**
     * 自定义模式：沿用消费方手写的 SnapshotLoader / QueryWriter 实现
     */
    CUSTOM
}
