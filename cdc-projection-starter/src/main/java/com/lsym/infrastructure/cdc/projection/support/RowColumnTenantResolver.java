package com.lsym.infrastructure.cdc.projection.support;

import com.lsym.infrastructure.cdc.projection.enums.ChangeType;
import com.lsym.infrastructure.cdc.projection.model.CdcRowChangeEvent;
import com.lsym.infrastructure.cdc.projection.spi.TenantResolver;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * 行数据列租户解析器，{@link TenantResolver} 的默认实现之一，多租户场景默认使用。
 *
 * <p>从行变更事件的行镜像中按列名提取租户标识。取值镜像遵循变更类型语义：
 * {@link ChangeType#DELETE} 只有删除前镜像，因此优先读取
 * {@code beforeImage}；{@code INSERT} 与 {@code UPDATE} 优先读取
 * {@code afterImage}，缺失时回退到 {@code beforeImage}，以兼容上游只下发部分镜像的情况。</p>
 *
 * <p>需要说明的实现依据：{@link CdcRowChangeEvent} 当前并未提供
 * {@code tenantColumnValue()} 之类的租户直取访问器，只暴露
 * {@code getBeforeImage()} 与 {@code getAfterImage()} 两个行镜像 Map，
 * 因此本实现按列名从行镜像中提取，列名默认取 {@code tenant_id}，
 * 与 {@link com.lsym.infrastructure.cdc.projection.spi.ProjectionDescriptor#tenantColumn()}
 * 的语义保持一致。</p>
 *
 * <h3>无租户列表的处理</h3>
 * <p>并非所有源表都带租户关联字段（共享表、配置表、参照表等）。本解析器通过
 * <b>无租户列豁免清单</b>（{@link #getTenantExemptTables()}）识别这类表：命中豁免清单的事件
 * 不再读取租户列，直接返回 {@link #getDefaultTenantId()}（默认 {@code 0L}，与仓库内
 * “非租户场景 tenantId=0” 约定一致），从而能被正常投影而不被误判为数据错误。</p>
 *
 * <p>豁免清单外的表仍按严格语义解析：列缺失、值为空、值空白、值非法统一抛出
 * {@link IllegalArgumentException}，由 {@code CdcRouteEngine} 按“丢弃该投影登记并告警”处理，
 * 本实现不静默返回默认租户，避免租户数据被写到错误租户下。也即是说，<b>只有显式声明为
 * 无租户的表才会落到默认租户</b>，其余表缺失租户字段仍属数据错误。</p>
 *
 * <p>本实现无状态且不可变，可安全地在多线程与多 Worker 之间共享。</p>
 *
 * @author lsym
 */
public class RowColumnTenantResolver implements TenantResolver {

    /**
     * 默认租户列名
     */
    public static final String DEFAULT_TENANT_COLUMN = "tenant_id";

    /**
     * 默认非租户租户标识
     */
    public static final long DEFAULT_NON_TENANT_ID = 0L;

    /**
     * 租户列名
     */
    private final String tenantColumn;

    /**
     * 无租户列豁免表的裸表名集合（小写），命中后直接返回 {@link #defaultTenantId}
     */
    private final Set<String> exemptBareNames;

    /**
     * 无租户列豁免表的 {@code schema.table} 全名集合（小写），命中后直接返回 {@link #defaultTenantId}
     */
    private final Set<String> exemptQualifiedNames;

    /**
     * 无租户列表的默认租户标识
     */
    private final long defaultTenantId;

    /**
     * 使用默认租户列名 {@value #DEFAULT_TENANT_COLUMN} 构造解析器，无豁免表、默认租户 {@value #DEFAULT_NON_TENANT_ID}。
     */
    public RowColumnTenantResolver() {
        this(DEFAULT_TENANT_COLUMN, null, null);
    }

    /**
     * 使用自定义租户列名构造解析器，无豁免表、默认租户 {@value #DEFAULT_NON_TENANT_ID}。
     *
     * @param tenantColumn 租户列名，为空时回退为 {@value #DEFAULT_TENANT_COLUMN}
     */
    public RowColumnTenantResolver(String tenantColumn) {
        this(tenantColumn, null, null);
    }

    /**
     * 使用自定义租户列名、无租户列豁免表与默认租户标识构造解析器。
     *
     * <p>豁免表清单支持裸表名（如 {@code oms_config}）或 {@code schema.table} 全名
     * （如 {@code oms_business.oms_config}），匹配时忽略大小写；未声明 schema 的事件按裸表名匹配，
     * 已携带 schema 的事件按 {@code schema.table} 全名优先、裸表名兜底匹配。</p>
     *
     * @param tenantColumn        租户列名，为空时回退为 {@value #DEFAULT_TENANT_COLUMN}
     * @param tenantExemptTables  无租户列豁免表清单，可为空（空则任何表都按严格语义解析）
     * @param defaultTenantId     无租户列表的默认租户标识，为空时取 {@value #DEFAULT_NON_TENANT_ID}
     */
    public RowColumnTenantResolver(String tenantColumn, Set<String> tenantExemptTables, Long defaultTenantId) {
        this.tenantColumn = isBlank(tenantColumn) ? DEFAULT_TENANT_COLUMN : tenantColumn.trim();
        this.exemptBareNames = new HashSet<>();
        this.exemptQualifiedNames = new HashSet<>();
        if (tenantExemptTables != null) {
            for (String raw : tenantExemptTables) {
                if (raw == null) {
                    continue;
                }
                String entry = raw.trim().toLowerCase();
                if (entry.isEmpty()) {
                    continue;
                }
                int dot = entry.lastIndexOf('.');
                if (dot > 0 && dot < entry.length() - 1) {
                    exemptQualifiedNames.add(entry);
                    exemptBareNames.add(entry.substring(dot + 1));
                } else {
                    exemptBareNames.add(entry);
                }
            }
        }
        this.defaultTenantId = defaultTenantId == null ? DEFAULT_NON_TENANT_ID : defaultTenantId;
    }

    /**
     * 从行镜像的租户列解析租户标识。
     *
     * <p>命中无租户列豁免清单的表直接返回 {@link #defaultTenantId}，不再读取租户列；
     * 其余表按严格语义解析。</p>
     *
     * @param event 行变更事件，不允许为空
     * @return 租户标识
     * @throws IllegalArgumentException 事件为空、非豁免表租户列缺失、值空白或值无法解析为数字时抛出，
     *                                  调用方应将该投影登记按丢弃并告警处理
     */
    @Override
    public Long resolveTenantId(CdcRowChangeEvent event) {
        if (event == null) {
            throw new IllegalArgumentException("行变更事件不能为空, 无法解析租户");
        }
        if (isTenantExempt(event)) {
            return Long.valueOf(defaultTenantId);
        }
        Object rawValue = readTenantColumnValue(event);
        if (rawValue == null) {
            throw new IllegalArgumentException(
                    "行变更事件租户列缺失或为空, 租户列: " + tenantColumn + ", 表: " + event.getTable());
        }
        if (rawValue instanceof Number) {
            return ((Number) rawValue).longValue();
        }
        String text = rawValue.toString().trim();
        if (text.isEmpty()) {
            throw new IllegalArgumentException(
                    "行变更事件租户列值为空白, 租户列: " + tenantColumn + ", 表: " + event.getTable());
        }
        try {
            return Long.valueOf(text);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    "行变更事件租户列值无法解析为租户标识, 租户列: " + tenantColumn + ", 表: " + event.getTable(), e);
        }
    }

    /**
     * 获取当前生效的租户列名，供装配层与观测输出使用。
     *
     * @return 租户列名
     */
    public String getTenantColumn() {
        return tenantColumn;
    }

    /**
     * 获取无租户列豁免表清单，供装配层与观测输出使用。
     *
     * @return 无租户列豁免表集合（小写规范化后的裸名与全名混合视图，只读）
     */
    public Set<String> getTenantExemptTables() {
        Set<String> view = new HashSet<>(exemptBareNames);
        view.addAll(exemptQualifiedNames);
        return view;
    }

    /**
     * 获取无租户列表的默认租户标识，供装配层与观测输出使用。
     *
     * @return 默认租户标识
     */
    public long getDefaultTenantId() {
        return defaultTenantId;
    }

    /**
     * 判断事件源表是否属于无租户列豁免表。
     *
     * <p>已携带 schema 的事件按 {@code schema.table} 全名优先、裸表名兜底；
     * 未携带 schema 的事件按裸表名匹配（事件 {@code table} 本身已为
     * {@code schema.table} 形式时同样退化为裸表名匹配）。</p>
     *
     * @param event 行变更事件，非空
     * @return true 表示命中豁免清单
     */
    private boolean isTenantExempt(CdcRowChangeEvent event) {
        String table = event.getTable();
        if (table == null) {
            return false;
        }
        String bare = bareName(table).toLowerCase();
        if (exemptBareNames.contains(bare)) {
            return true;
        }
        String schema = event.getSchema();
        if (schema != null && !schema.trim().isEmpty()) {
            String qualified = (schema.trim() + "." + table.trim()).toLowerCase();
            return exemptQualifiedNames.contains(qualified);
        }
        return false;
    }

    /**
     * 取表名的裸名（去除可能的 {@code schema.} 前缀）。
     *
     * @param table 表名，非空
     * @return 裸表名
     */
    private static String bareName(String table) {
        String trimmed = table.trim();
        int dot = trimmed.lastIndexOf('.');
        return dot > 0 && dot < trimmed.length() - 1 ? trimmed.substring(dot + 1) : trimmed;
    }

    /**
     * 按变更类型选择行镜像并读取租户列原始值。
     *
     * <p>DELETE 只有删除前镜像；其余变更类型优先读取变更后镜像，
     * 缺失时回退到变更前镜像。</p>
     *
     * @param event 行变更事件
     * @return 租户列原始值，缺失时返回 {@code null}
     */
    private Object readTenantColumnValue(CdcRowChangeEvent event) {
        boolean deleteFirst = ChangeType.DELETE == event.getChangeType();
        Map<String, Object> primary = deleteFirst ? event.getBeforeImage() : event.getAfterImage();
        Map<String, Object> fallback = deleteFirst ? event.getAfterImage() : event.getBeforeImage();
        Object value = readColumn(primary);
        return value != null ? value : readColumn(fallback);
    }

    /**
     * 从单个行镜像读取租户列值，列名先精确匹配，再忽略大小写匹配。
     *
     * @param image 行镜像，可为空
     * @return 租户列值，缺失时返回 {@code null}
     */
    private Object readColumn(Map<String, Object> image) {
        if (image == null || image.isEmpty()) {
            return null;
        }
        Object exact = image.get(tenantColumn);
        if (exact != null) {
            return exact;
        }
        for (Map.Entry<String, Object> entry : image.entrySet()) {
            if (entry.getKey() != null && tenantColumn.equalsIgnoreCase(entry.getKey())) {
                return entry.getValue();
            }
        }
        return null;
    }

    /**
     * 判断字符串是否为空或全空白。
     *
     * @param text 待判断字符串
     * @return true 表示为空或全空白
     */
    private static boolean isBlank(String text) {
        return text == null || text.trim().isEmpty();
    }
}
