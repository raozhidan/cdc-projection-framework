package com.lsym.infrastructure.cdc.projection.mapping.schema;

import java.sql.DatabaseMetaData;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * 单表结构快照。
 *
 * <p>列查找大小写不敏感：H2 默认上报大写标识符、MySQL Linux 默认小写，
 * 同一份小写配置需在两种引擎下均可解析；但 {@link ColumnDefinition#columnName()}
 * 保留驱动上报的原始大小写，SQL 生成时原样输出。</p>
 *
 * <p>列名索引在构造时一次性构建，{@link #findColumn} 和 {@link #hasColumn}
 * 均为 O(1) 查找，不产生重复构建开销。</p>
 *
 * <p>主键列集合来自 {@link DatabaseMetaData#getPrimaryKeys}（小写归一），
 * 支撑写列原则：INSERT 用源表主键值保证读表与源表主键一致、幂等重放同主键；
 * UPDATE 一律不改主键。</p>
 *
 * <p>本类不可变，访问器方法 {@link #tableName()} / {@link #columns()} 与
 * 原 record 语义一致，可平滑替换。</p>
 *
 * @author lsym
 */
public final class TableSchema {

    private final String tableName;
    private final List<ColumnDefinition> columns;

    /**
     * 小写列名 → 列定义索引，构造时一次性构建。
     */
    private final Map<String, ColumnDefinition> columnIndex;

    /**
     * 主键列名集合（小写归一，组合主键含全部列），可为空集（表无主键或元数据缺失）。
     */
    private final Set<String> primaryKeyColumns;

    /**
     * 兼容构造：无主键元数据（主键集合为空，主键相关写入规则退化为不识别）。
     *
     * @param tableName 表名
     * @param columns   列定义清单，可空按空清单处理
     */
    public TableSchema(String tableName, List<ColumnDefinition> columns) {
        this(tableName, columns, Set.of());
    }

    /**
     * 规范化构造，冻结列清单并一次性构建大小写不敏感索引。
     *
     * @param tableName        表名
     * @param columns          列定义清单，可空按空清单处理
     * @param primaryKeyColumns 主键列名集合，大小写不敏感存储，可空按空集处理
     */
    public TableSchema(String tableName, List<ColumnDefinition> columns, Set<String> primaryKeyColumns) {
        this.tableName = tableName;
        this.columns = columns == null ? Collections.emptyList() : List.copyOf(columns);
        LinkedHashMap<String, ColumnDefinition> idx = new LinkedHashMap<>();
        for (ColumnDefinition col : this.columns) {
            if (col != null && col.columnName() != null) {
                idx.putIfAbsent(col.columnName().toLowerCase(Locale.ROOT), col);
            }
        }
        this.columnIndex = Collections.unmodifiableMap(idx);
        Set<String> pk = new java.util.LinkedHashSet<>();
        if (primaryKeyColumns != null) {
            for (String key : primaryKeyColumns) {
                if (key != null) {
                    pk.add(key.toLowerCase(Locale.ROOT));
                }
            }
        }
        this.primaryKeyColumns = Collections.unmodifiableSet(pk);
    }

    /**
     * 表名访问器。
     *
     * @return 表名
     */
    public String tableName() {
        return tableName;
    }

    /**
     * 列定义清单访问器（不可变）。
     *
     * @return 列定义清单
     */
    public List<ColumnDefinition> columns() {
        return columns;
    }

    /**
     * 按列名大小写不敏感查找列定义，O(1)。
     *
     * @param name 列名，可空
     * @return 列定义，未找到返回 null
     */
    public ColumnDefinition findColumn(String name) {
        if (name == null) {
            return null;
        }
        return columnIndex.get(name.toLowerCase(Locale.ROOT));
    }

    /**
     * 按列名大小写不敏感判断列是否存在，O(1)。
     *
     * @param name 列名，可空
     * @return true 表示存在
     */
    public boolean hasColumn(String name) {
        if (name == null) {
            return false;
        }
        return columnIndex.containsKey(name.toLowerCase(Locale.ROOT));
    }

    /**
     * 按列名大小写不敏感判断是否为主键列。
     *
     * <p>写列原则依据：主键列 INSERT 时写入源表主键值（含自增主键显式写入），
     * UPDATE 的 SET 子句一律排除。元数据缺失（空集合）时返回 false，
     * 写入规则退化为不识别主键。</p>
     *
     * @param name 列名，可空
     * @return true 表示主键列
     */
    public boolean isPrimaryKey(String name) {
        if (name == null) {
            return false;
        }
        return primaryKeyColumns.contains(name.toLowerCase(Locale.ROOT));
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof TableSchema other)) {
            return false;
        }
        return Objects.equals(tableName, other.tableName)
                && Objects.equals(columns, other.columns)
                && Objects.equals(primaryKeyColumns, other.primaryKeyColumns);
    }

    @Override
    public int hashCode() {
        return Objects.hash(tableName, columns, primaryKeyColumns);
    }

    @Override
    public String toString() {
        return "TableSchema[tableName=" + tableName + ", columns=" + columns
                + ", primaryKeys=" + primaryKeyColumns + "]";
    }
}
