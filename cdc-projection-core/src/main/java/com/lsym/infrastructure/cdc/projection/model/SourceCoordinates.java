package com.lsym.infrastructure.cdc.projection.model;

import lombok.Builder;
import lombok.Getter;
import lombok.ToString;

import java.io.Serializable;

/**
 * 源事务/位点坐标，用于消息去重与断点恢复的身份标识。
 *
 * <p>等价于方案中的消息唯一键来源，例如
 * {@code database@logfileName:logfileOffset}（{@code oms_order@binlog.000128:882341}）。</p>
 *
 * @author lsym
 */
@Getter
@Builder
@ToString
public class SourceCoordinates implements Serializable {

    private static final long serialVersionUID = 1L;

    /**
     * 源数据库名
     */
    private final String database;

    /**
     * Binlog 文件名
     */
    private final String logfileName;

    /**
     * Binlog 文件内偏移量
     */
    private final Long logfileOffset;

    /**
     * 变更时间戳（毫秒）
     */
    private final Long timestamp;

    /**
     * 构建消息唯一键。
     *
     * <p>格式：{@code database@logfileName:logfileOffset}，为空字段时跳过，
     * 全部为空返回 {@code null}（由消费端幂等层兜底）。</p>
     *
     * @return 消息唯一键
     */
    public String toMessageKey() {
        if (database == null && logfileName == null && logfileOffset == null) {
            return null;
        }
        StringBuilder key = new StringBuilder();
        if (database != null) {
            key.append(database);
        }
        key.append('@');
        if (logfileName != null) {
            key.append(logfileName);
        }
        if (logfileOffset != null) {
            key.append(':').append(logfileOffset);
        }
        return key.toString();
    }
}
