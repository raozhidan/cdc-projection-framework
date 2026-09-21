package com.lsym.infrastructure.cdc.projection.model;

import com.lsym.infrastructure.cdc.projection.enums.SourceType;
import lombok.Builder;
import lombok.Getter;
import lombok.ToString;

import java.io.Serializable;

/**
 * 投影任务合并登记入参。
 *
 * <p>Registrar 按 {@code (tenantId, projectionCode, aggregateId)} 唯一键合并：
 * requestedVersion 取大、dirtyScope 按位或、taskRevision 原子递增。</p>
 *
 * @author lsym
 */
@Getter
@Builder
@ToString
public class ProjectionRegister implements Serializable {

    private static final long serialVersionUID = 1L;

    /**
     * 租户
     */
    private final Long tenantId;

    /**
     * 投影编码
     */
    private final String projectionCode;

    /**
     * 聚合根标识
     */
    private final String aggregateId;

    /**
     * 最新请求的 Owner Version（合并时取大）
     */
    private final Long requestedVersion;

    /**
     * Dirty Scope 位图（合并时按位或）
     */
    private final Integer dirtyScope;

    /**
     * 任务来源（CDC/REPAIR/RECONCILE/MIGRATION）
     */
    private final SourceType sourceType;
}
