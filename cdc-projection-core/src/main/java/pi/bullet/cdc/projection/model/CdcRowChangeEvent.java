package pi.bullet.cdc.projection.model;

import pi.bullet.cdc.projection.enums.ChangeType;
import java.io.Serializable;
import java.util.Map;

/**
 * 行变更事件，CdcSource 的消费契约载体。
 *
 * <p>承载 Binlog 行级变更的完整信息（含删除前镜像），由 CDC 消费端
 * 通过路由引擎解析出 {@code (tenantId, aggregateId)} 与脏范围后登记任务。</p>
 *
 * @author bullet
 */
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

    /**
     * Creates a new {@code CdcRowChangeEvent} instance.
     *
     * @param sourceCoordinates 源坐标（消息唯一键与断点恢复的身份标识）
     * @param database 源数据库名
     * @param schema 源 schema 名
     * @param table 源表名
     * @param changeType 变更类型
     * @param beforeImage 变更前行数据（DELETE 必需，UPDATE 可为空）
     * @param afterImage 变更后行数据（INSERT 必需）
     * @param changedColumns UPDATE 变更列集合（非 UPDATE 时为空集合）
     */
    CdcRowChangeEvent(final SourceCoordinates sourceCoordinates, final String database, final String schema, final String table, final ChangeType changeType, final Map<String, Object> beforeImage, final Map<String, Object> afterImage, final java.util.Set<String> changedColumns) {
        this.sourceCoordinates = sourceCoordinates;
        this.database = database;
        this.schema = schema;
        this.table = table;
        this.changeType = changeType;
        this.beforeImage = beforeImage;
        this.afterImage = afterImage;
        this.changedColumns = changedColumns;
    }

    public static class CdcRowChangeEventBuilder {
        private SourceCoordinates sourceCoordinates;
        private String database;
        private String schema;
        private String table;
        private ChangeType changeType;
        private Map<String, Object> beforeImage;
        private Map<String, Object> afterImage;
        private java.util.Set<String> changedColumns;

        CdcRowChangeEventBuilder() {
        }

        /**
         * 源坐标（消息唯一键与断点恢复的身份标识）
         * @return {@code this}.
         */
        public CdcRowChangeEvent.CdcRowChangeEventBuilder sourceCoordinates(final SourceCoordinates sourceCoordinates) {
            this.sourceCoordinates = sourceCoordinates;
            return this;
        }

        /**
         * 源数据库名
         * @return {@code this}.
         */
        public CdcRowChangeEvent.CdcRowChangeEventBuilder database(final String database) {
            this.database = database;
            return this;
        }

        /**
         * 源 schema 名
         * @return {@code this}.
         */
        public CdcRowChangeEvent.CdcRowChangeEventBuilder schema(final String schema) {
            this.schema = schema;
            return this;
        }

        /**
         * 源表名
         * @return {@code this}.
         */
        public CdcRowChangeEvent.CdcRowChangeEventBuilder table(final String table) {
            this.table = table;
            return this;
        }

        /**
         * 变更类型
         * @return {@code this}.
         */
        public CdcRowChangeEvent.CdcRowChangeEventBuilder changeType(final ChangeType changeType) {
            this.changeType = changeType;
            return this;
        }

        /**
         * 变更前行数据（DELETE 必需，UPDATE 可为空）
         * @return {@code this}.
         */
        public CdcRowChangeEvent.CdcRowChangeEventBuilder beforeImage(final Map<String, Object> beforeImage) {
            this.beforeImage = beforeImage;
            return this;
        }

        /**
         * 变更后行数据（INSERT 必需）
         * @return {@code this}.
         */
        public CdcRowChangeEvent.CdcRowChangeEventBuilder afterImage(final Map<String, Object> afterImage) {
            this.afterImage = afterImage;
            return this;
        }

        /**
         * UPDATE 变更列集合（非 UPDATE 时为空集合）
         * @return {@code this}.
         */
        public CdcRowChangeEvent.CdcRowChangeEventBuilder changedColumns(final java.util.Set<String> changedColumns) {
            this.changedColumns = changedColumns;
            return this;
        }

        public CdcRowChangeEvent build() {
            return new CdcRowChangeEvent(this.sourceCoordinates, this.database, this.schema, this.table, this.changeType, this.beforeImage, this.afterImage, this.changedColumns);
        }

        @Override
        public String toString() {
            return "CdcRowChangeEvent.CdcRowChangeEventBuilder(sourceCoordinates=" + this.sourceCoordinates + ", database=" + this.database + ", schema=" + this.schema + ", table=" + this.table + ", changeType=" + this.changeType + ", beforeImage=" + this.beforeImage + ", afterImage=" + this.afterImage + ", changedColumns=" + this.changedColumns + ")";
        }
    }

    public static CdcRowChangeEvent.CdcRowChangeEventBuilder builder() {
        return new CdcRowChangeEvent.CdcRowChangeEventBuilder();
    }

    /**
     * 源坐标（消息唯一键与断点恢复的身份标识）
     */
    public SourceCoordinates getSourceCoordinates() {
        return this.sourceCoordinates;
    }

    /**
     * 源数据库名
     */
    public String getDatabase() {
        return this.database;
    }

    /**
     * 源 schema 名
     */
    public String getSchema() {
        return this.schema;
    }

    /**
     * 源表名
     */
    public String getTable() {
        return this.table;
    }

    /**
     * 变更类型
     */
    public ChangeType getChangeType() {
        return this.changeType;
    }

    /**
     * 变更前行数据（DELETE 必需，UPDATE 可为空）
     */
    public Map<String, Object> getBeforeImage() {
        return this.beforeImage;
    }

    /**
     * 变更后行数据（INSERT 必需）
     */
    public Map<String, Object> getAfterImage() {
        return this.afterImage;
    }

    /**
     * UPDATE 变更列集合（非 UPDATE 时为空集合）
     */
    public java.util.Set<String> getChangedColumns() {
        return this.changedColumns;
    }

    @Override
    public String toString() {
        return "CdcRowChangeEvent(sourceCoordinates=" + this.getSourceCoordinates() + ", database=" + this.getDatabase() + ", schema=" + this.getSchema() + ", table=" + this.getTable() + ", changeType=" + this.getChangeType() + ", beforeImage=" + this.getBeforeImage() + ", afterImage=" + this.getAfterImage() + ", changedColumns=" + this.getChangedColumns() + ")";
    }
}
