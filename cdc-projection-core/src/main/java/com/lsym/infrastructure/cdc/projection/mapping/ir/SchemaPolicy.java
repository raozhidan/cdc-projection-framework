package com.lsym.infrastructure.cdc.projection.mapping.ir;

import com.lsym.infrastructure.cdc.projection.mapping.DiffMode;

/**
 * 启动期 schema 校验策略。
 *
 * @param diffMode              校验模式：OFF 不读取元数据；VALIDATE 读取源表与目标表
 *                              元数据并执行兼容性规则，存在致命不兼容时启动失败
 * @param fingerprintEnabled    是否计算并记录 schema 指纹，用于检测结构漂移
 * @param refreshEndpointEnabled 是否暴露运行时 schema 刷新端点
 */
public record SchemaPolicy(
        DiffMode diffMode,
        boolean fingerprintEnabled,
        boolean refreshEndpointEnabled
) {
}
