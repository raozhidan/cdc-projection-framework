package pi.bullet.cdc.projection.model;

import java.io.Serializable;

/**
 * 源事务/位点坐标，用于消息去重与断点恢复的身份标识。
 *
 * <p>等价于方案中的消息唯一键来源，例如
 * {@code database@logfileName:logfileOffset}（{@code oms_order@binlog.000128:882341}）。</p>
 *
 * @author bullet
 */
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

    /**
     * Creates a new {@code SourceCoordinates} instance.
     *
     * @param database 源数据库名
     * @param logfileName Binlog 文件名
     * @param logfileOffset Binlog 文件内偏移量
     * @param timestamp 变更时间戳（毫秒）
     */
    SourceCoordinates(final String database, final String logfileName, final Long logfileOffset, final Long timestamp) {
        this.database = database;
        this.logfileName = logfileName;
        this.logfileOffset = logfileOffset;
        this.timestamp = timestamp;
    }

    public static class SourceCoordinatesBuilder {
        private String database;
        private String logfileName;
        private Long logfileOffset;
        private Long timestamp;

        SourceCoordinatesBuilder() {
        }

        /**
         * 源数据库名
         * @return {@code this}.
         */
        public SourceCoordinates.SourceCoordinatesBuilder database(final String database) {
            this.database = database;
            return this;
        }

        /**
         * Binlog 文件名
         * @return {@code this}.
         */
        public SourceCoordinates.SourceCoordinatesBuilder logfileName(final String logfileName) {
            this.logfileName = logfileName;
            return this;
        }

        /**
         * Binlog 文件内偏移量
         * @return {@code this}.
         */
        public SourceCoordinates.SourceCoordinatesBuilder logfileOffset(final Long logfileOffset) {
            this.logfileOffset = logfileOffset;
            return this;
        }

        /**
         * 变更时间戳（毫秒）
         * @return {@code this}.
         */
        public SourceCoordinates.SourceCoordinatesBuilder timestamp(final Long timestamp) {
            this.timestamp = timestamp;
            return this;
        }

        public SourceCoordinates build() {
            return new SourceCoordinates(this.database, this.logfileName, this.logfileOffset, this.timestamp);
        }

        @Override
        public String toString() {
            return "SourceCoordinates.SourceCoordinatesBuilder(database=" + this.database + ", logfileName=" + this.logfileName + ", logfileOffset=" + this.logfileOffset + ", timestamp=" + this.timestamp + ")";
        }
    }

    public static SourceCoordinates.SourceCoordinatesBuilder builder() {
        return new SourceCoordinates.SourceCoordinatesBuilder();
    }

    /**
     * 源数据库名
     */
    public String getDatabase() {
        return this.database;
    }

    /**
     * Binlog 文件名
     */
    public String getLogfileName() {
        return this.logfileName;
    }

    /**
     * Binlog 文件内偏移量
     */
    public Long getLogfileOffset() {
        return this.logfileOffset;
    }

    /**
     * 变更时间戳（毫秒）
     */
    public Long getTimestamp() {
        return this.timestamp;
    }

    @Override
    public String toString() {
        return "SourceCoordinates(database=" + this.getDatabase() + ", logfileName=" + this.getLogfileName() + ", logfileOffset=" + this.getLogfileOffset() + ", timestamp=" + this.getTimestamp() + ")";
    }
}
