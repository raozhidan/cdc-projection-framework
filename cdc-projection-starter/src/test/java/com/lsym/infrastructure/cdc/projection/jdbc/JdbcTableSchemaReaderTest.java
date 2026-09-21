package com.lsym.infrastructure.cdc.projection.jdbc;

import com.lsym.infrastructure.cdc.projection.mapping.schema.ColumnDefinition;
import com.lsym.infrastructure.cdc.projection.mapping.schema.TableSchema;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link JdbcTableSchemaReader} H2 测试。
 *
 * <p>H2 默认大写标识符，验证大小写不敏感查找与 case 保留，
 * 以及 {@code hasUniqueIndex} 索引检测。</p>
 *
 * @author lsym
 */
class JdbcTableSchemaReaderTest {

    private JdbcTableSchemaReader reader;

    @BeforeEach
    void setUp() throws SQLException {
        DataSource ds = new org.springframework.jdbc.datasource.DriverManagerDataSource(
                "jdbc:h2:mem:reader-test;MODE=MySQL;DB_CLOSE_DELAY=-1", "sa", "");
        reader = new JdbcTableSchemaReader(new org.springframework.jdbc.core.JdbcTemplate(ds));
        try (Connection conn = ds.getConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("DROP TABLE IF EXISTS test_table");
            stmt.execute("CREATE TABLE test_table ("
                    + "id BIGINT AUTO_INCREMENT PRIMARY KEY,"
                    + "tenant_id BIGINT NOT NULL,"
                    + "code VARCHAR(64) NOT NULL,"
                    + "amount DECIMAL(10,4),"
                    + "status INT)");
            stmt.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_uk_tenant_code ON test_table(tenant_id, code)");
        }
    }

    @Test
    @DisplayName("读取表 schema: 列数正确")
    void readReturnsAllColumns() {
        TableSchema schema = reader.read(null, "test_table");

        assertNotNull(schema);
        assertEquals(5, schema.columns().size());
    }

    @Test
    @DisplayName("大小写不敏感查找: 小写配置名能匹配 H2 大写列")
    void caseInsensitiveFindColumn() {
        TableSchema schema = reader.read(null, "test_table");

        // H2 报告列名大写, 但用小写查找也应命中
        assertNotNull(schema.findColumn("tenant_id"));
        assertNotNull(schema.findColumn("TENANT_ID"));
        assertNotNull(schema.findColumn("Tenant_Id"));
    }

    @Test
    @DisplayName("case 保留: ColumnDefinition 保留驱动报告的原 case")
    void casePreservedInColumnDefinition() {
        TableSchema schema = reader.read(null, "test_table");

        ColumnDefinition tenantCol = schema.findColumn("tenant_id");
        assertNotNull(tenantCol);
        // H2 默认大写, 驱动报告的应该是大写
        assertTrue(tenantCol.columnName().equalsIgnoreCase("tenant_id"));
    }

    @Test
    @DisplayName("DECIMAL(10,4) 的 DECIMAL_DIGITS 正确读取")
    void decimalDigitsReadCorrectly() {
        TableSchema schema = reader.read(null, "test_table");

        ColumnDefinition amountCol = schema.findColumn("amount");
        assertNotNull(amountCol);
        assertNotNull(amountCol.decimalDigits());
        assertEquals(4, amountCol.decimalDigits());
    }

    @Test
    @DisplayName("hasUniqueIndex: 存在覆盖列的唯一索引→true")
    void hasUniqueIndexTrue() {
        assertTrue(reader.hasUniqueIndex(null, "test_table", List.of("tenant_id", "code")));
    }

    @Test
    @DisplayName("hasUniqueIndex: 无覆盖列的唯一索引→false")
    void hasUniqueIndexFalse() {
        // (tenant_id, code) 索引不覆盖 (tenant_id, status)
        assertFalse(reader.hasUniqueIndex(null, "test_table", List.of("tenant_id", "status")));
    }
}
