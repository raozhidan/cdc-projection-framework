package com.lsym.infrastructure.cdc.projection.model;

import com.lsym.infrastructure.cdc.projection.enums.ChangeType;
import lombok.Builder;
import lombok.Getter;
import lombok.ToString;

import java.io.Serializable;
import java.util.Map;

/**
 * 行变更事件，CdcSource 的消费契约载体。
 *
 * <p>承载 Binlog 行级变更的完整信息（含删除前镜像），由 CDC 消费端
 * 通过路由引擎解析出 {@code (tenantId, aggregateId)} 与脏范围后登记任务。</p>
 *
 * @author lsym
 */
@Getter
@Builder
@ToString
public class CdcRowChangeEvent implements Serializable {

    private static final long serialVersionUID = 1L;

    /**
     * 源坐标（消息唯一键与断点恢复的身份标识）
     */
    private final SourceCoordinates sourceCoordinates;

    /**
     * 源数据库名
     */
    private final String database;

    /**
     * 源 schema 名
     */
    private final String schema;

    /**
     * 源表名
     */
    private final String table;

    /**
     * 变更类型
     */
    private final ChangeType changeType;

    /**
     * 变更前行数据（DELETE 必需，UPDATE 可为空）
     */
    private final Map<String, Object> beforeImage;

    /**
     * 变更后行数据（INSERT 必需）
     */
    private final Map<String, Object> afterImage;

    /**
     * UPDATE 变更列集合（非 UPDATE 时为空集合）
     */
    private final java.util.Set<String> changedColumns;
}
