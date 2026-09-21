package com.lsym.infrastructure.cdc.projection.jdbc;

import com.lsym.infrastructure.cdc.projection.mapping.schema.ColumnDefinition;
import com.lsym.infrastructure.cdc.projection.mapping.schema.TableSchema;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * 通过 JDBC {@link DatabaseMetaData} 读取表 schema。
 *
 * <p>支持 MySQL（小写标识符）与 H2（大写标识符）的候选阶梯查找，
 * 列名大小写不敏感匹配但原样保留。用于启动期 DDL 内省与 schema 漂移检测。</p>
 *
 * @author lsym
 */
public class JdbcTableSchemaReader {

    private final JdbcTemplate jdbcTemplate;

    public JdbcTableSchemaReader(JdbcTemplate jdbcTemplate) {
        if (jdbcTemplate == null) {
            throw new IllegalArgumentException("JdbcTemplate 不能为空");
        }
        this.jdbcTemplate = jdbcTemplate;
    }

    /**
     * 读取表 schema（含主键列集合）。
     *
     * @param schemaName schema 名，可为空
     * @param tableName  表名
     * @return 表 schema
     */
    public TableSchema read(String schemaName, String tableName) {
        DataSource ds = jdbcTemplate.getDataSource();
        if (ds == null) {
            throw new IllegalStateException("JdbcTemplate 未绑定 DataSource");
        }
        try (Connection conn = ds.getConnection()) {
            DatabaseMetaData meta = conn.getMetaData();
            List<ColumnDefinition> columns = readColumns(meta, schemaName, tableName);
            if (columns.isEmpty()) {
                throw new IllegalStateException("表不存在或无列: " + schemaName + "." + tableName);
            }
            Set<String> primaryKeys = readPrimaryKeys(meta, schemaName, tableName);
            return new TableSchema(columns.get(0).tableName(), columns, primaryKeys);
        } catch (SQLException e) {
            throw new IllegalStateException("读取表 schema 失败: " + schemaName + "." + tableName, e);
        }
    }

    /**
     * 读取表的主键列集合（组合主键含全部列，小写归一）。
     *
     * <p>候选阶梯与 {@link #readColumns} 一致；所有候选均未命中或表无主键时返回空集，
     * 写入层按"未识别主键"降级。主键元数据用于写列原则：
     * INSERT 写入源表主键值，UPDATE 的 SET 子句排除主键列。</p>
     */
    private Set<String> readPrimaryKeys(DatabaseMetaData meta, String schemaName, String tableName)
            throws SQLException {
        for (String[] candidate : candidates(schemaName, tableName)) {
            String catalog = candidate[0], schema = candidate[1], table = candidate[2];
            try (ResultSet rs = meta.getPrimaryKeys(catalog, schema, table)) {
                Set<String> keys = new LinkedHashSet<>();
                while (rs.next()) {
                    String col = rs.getString("COLUMN_NAME");
                    if (col != null) {
                        keys.add(col.toLowerCase(Locale.ROOT));
                    }
                }
                if (!keys.isEmpty()) {
                    return keys;
                }
            } catch (SQLException ignored) {
                // 候选不匹配，继续
            }
        }
        return Set.of();
    }

    /**
     * 检查表是否有覆盖指定列的唯一索引（PRIMARY KEY 或 UNIQUE）。
     *
     * @param schemaName  schema 名
     * @param tableName   表名
     * @param columnNames 需要被唯一索引覆盖的列名
     * @return true 表示存在覆盖这些列的唯一索引
     */
    public boolean hasUniqueIndex(String schemaName, String tableName, List<String> columnNames) {
        DataSource ds = jdbcTemplate.getDataSource();
        if (ds == null) {
            return false;
        }
        Set<String> required = new LinkedHashSet<>();
        for (String c : columnNames) {
            required.add(c.toLowerCase(Locale.ROOT));
        }
        try (Connection conn = ds.getConnection()) {
            DatabaseMetaData meta = conn.getMetaData();
            for (String[] candidate : candidates(schemaName, tableName)) {
                String catalog = candidate[0], schema = candidate[1], table = candidate[2];
                try (ResultSet rs = meta.getIndexInfo(catalog, schema, table, true, false)) {
                    Set<String> idxCols = new LinkedHashSet<>();
                    String lastIndex = null;
                    while (rs.next()) {
                        String indexName = rs.getString("INDEX_NAME");
                        if (lastIndex != null && !lastIndex.equals(indexName)) {
                            if (required.equals(idxCols)) {
                                return true;
                            }
                            idxCols.clear();
                        }
                        lastIndex = indexName;
                        String col = rs.getString("COLUMN_NAME");
                        if (col != null) {
                            idxCols.add(col.toLowerCase(Locale.ROOT));
                        }
                    }
                    if (!idxCols.isEmpty() && required.equals(idxCols)) {
                        return true;
                    }
                } catch (SQLException ignored) {
                    // 候选不匹配，继续
                }
            }
        } catch (SQLException e) {
            return false;
        }
        return false;
    }

    private List<ColumnDefinition> readColumns(DatabaseMetaData meta, String schemaName, String tableName)
            throws SQLException {
        for (String[] candidate : candidates(schemaName, tableName)) {
            String catalog = candidate[0], schema = candidate[1], table = candidate[2];
            try (ResultSet rs = meta.getColumns(catalog, schema, table, null)) {
                List<ColumnDefinition> cols = new ArrayList<>();
                while (rs.next()) {
                    cols.add(new ColumnDefinition(
                            rs.getString("TABLE_NAME"),
                            rs.getString("COLUMN_NAME"),
                            rs.getString("TYPE_NAME"),
                            rs.getInt("DATA_TYPE"),
                            rs.getInt("COLUMN_SIZE"),
                            (Integer) rs.getObject("DECIMAL_DIGITS"),
                            rs.getInt("NULLABLE"),
                            rs.getString("COLUMN_DEF"),
                            readIsGenerated(rs),
                            readIsAutoincrement(rs),
                            rs.getInt("ORDINAL_POSITION")
                    ));
                }
                if (!cols.isEmpty()) {
                    return cols;
                }
            } catch (SQLException ignored) {
                // 候选不匹配，继续
            }
        }
        return List.of();
    }

    private String readIsGenerated(ResultSet rs) throws SQLException {
        try {
            return rs.getString("IS_GENERATEDCOLUMN");
        } catch (SQLException e) {
            try {
                return rs.getString("IS_GENERATED");
            } catch (SQLException ignored) {
                return "NO";
            }
        }
    }

    private String readIsAutoincrement(ResultSet rs) {
        try {
            return rs.getString("IS_AUTOINCREMENT");
        } catch (SQLException e) {
            return "NO";
        }
    }

    /**
     * 候选阶梯：(catalog=schema, schema=null) → (catalog=null, schema=schema)，
     * 每个尝试原值、大写、小写。镜像 JdbcEventBusSchemaInitializer 的 findColumn 模式。
     */
    private List<String[]> candidates(String schemaName, String tableName) {
        List<String[]> result = new ArrayList<>();
        if (schemaName == null || schemaName.isBlank()) {
            result.add(new String[]{null, null, tableName});
            result.add(new String[]{null, null, tableName.toUpperCase(Locale.ROOT)});
            result.add(new String[]{null, null, tableName.toLowerCase(Locale.ROOT)});
        } else {
            for (String variant : new String[]{schemaName, schemaName.toUpperCase(Locale.ROOT), schemaName.toLowerCase(Locale.ROOT)}) {
                result.add(new String[]{variant, null, tableName});
                result.add(new String[]{variant, null, tableName.toUpperCase(Locale.ROOT)});
                result.add(new String[]{variant, null, tableName.toLowerCase(Locale.ROOT)});
                result.add(new String[]{null, variant, tableName});
                result.add(new String[]{null, variant, tableName.toUpperCase(Locale.ROOT)});
                result.add(new String[]{null, variant, tableName.toLowerCase(Locale.ROOT)});
            }
        }
        return result;
    }
}
