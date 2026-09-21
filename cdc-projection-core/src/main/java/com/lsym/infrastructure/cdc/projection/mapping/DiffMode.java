package com.lsym.infrastructure.cdc.projection.mapping;

/**
 * 启动期列差异校验模式。
 *
 * @author lsym
 */
public enum DiffMode {

    /**
     * 关闭：不读取数据库元数据，SQL 纯由配置生成，非生产支持
     */
    OFF,

    /**
     * 校验：读取源表与目标表元数据并执行 R1-R14 规则，存在 FATAL 时启动即失败
     */
    VALIDATE
}
