package com.lsym.infrastructure.cdc.projection.spi;

import java.util.Set;

/**
 * 投影描述符 SPI，由消费方为每个投影声明一份。
 *
 * <p>声明投影编码、源表清单、聚合键列、读表与业务唯一键。
 * 源表清单即路由 fan-out 与订阅白名单的同源管理依据。</p>
 *
 * @author lsym
 */
public interface ProjectionDescriptor {

    /**
     * 投影编码，唯一键 {@code (tenantId, projectionCode, aggregateId)} 的核心。
     *
     * @return 投影编码
     */
    String projectionCode();

    /**
     * 服务本投影的源表清单（不含 Query 表、任务表、控制表）。
     *
     * <p>源表可使用裸表名，也可使用 {@code schema.table}。标准映射描述符对带 schema
     * 的源绑定同时提供 qualified 与 bare 名称：qualified 名称用于 CDC 事件的精确路由，
     * bare 名称用于 schema 缺失事件的兼容查找。</p>
     *
     * @return 源表集合
     */
    Set<String> sourceTables();

    /**
     * 返回带 schema 的源表清单，用于 CDC {@code schema.table} 精确路由。
     *
     * <p>默认返回空集合，保持手写旧式裸表描述符的兼容语义。标准映射描述符会返回
     * 所有带 schema 的源绑定；实现该方法的描述符仍应通过 {@link #sourceTables()}
     * 同时公开裸表名，以支持 schema 缺失事件。</p>
     *
     * @return 归一化前的 schema.table 源表集合
     */
    default Set<String> qualifiedSourceTables() {
        return Set.of();
    }

    /**
     * 从头表源行数据（含删除前镜像）定位聚合根的默认列名。
     *
     * <p>单表投影直接返回此列；聚合投影中行表/扩展表的外键列名可能不同，
     * 应 override {@link #aggregateKeyColumnFor(String)} 按事件源表返回对应列。</p>
     *
     * @return 聚合键列名
     */
    String aggregateKeyColumn();

    /**
     * 按事件源表返回定位聚合根的列名。
     *
     * <p>默认实现直接返回 {@link #aggregateKeyColumn()}，适用于单表投影或
     * 所有源表外键列名与头表聚合键同名的聚合投影。行表外键列名不同时必须 override。</p>
     *
     * @param sourceTable 触发本次 CDC 事件的源表名，非空
     * @return 该源表中用于定位聚合根的列名
     */
    default String aggregateKeyColumnFor(String sourceTable) {
        return aggregateKeyColumn();
    }

    /**
     * 头表源行中 Owner Version 的列名，默认 {@code version}。
     *
     * <p>行表/扩展表没有版本列时，{@link #versionColumnFor(String)} 应返回 null，
     * 路由引擎将把该事件的 requestedVersion 兜底为 0。</p>
     *
     * @return 头表版本列名
     */
    default String versionColumn() {
        return "version";
    }

    /**
     * 按事件源表返回 Owner Version 列名。
     *
     * <p>默认实现返回 {@link #versionColumn()}。行表无版本列时 override 返回 null，
     * 路由引擎会把 requestedVersion 兜底为 0，由 Worker 按头表实际版本追赶。</p>
     *
     * @param sourceTable 触发本次 CDC 事件的源表名，非空
     * @return 该源表的版本列名，或 null 表示该源表无版本列
     */
    default String versionColumnFor(String sourceTable) {
        return versionColumn();
    }

    /**
     * 从行数据定位租户的列名，为空时使用 {@link TenantResolver} 的单租户常量实现。
     *
     * @return 租户列名，可空
     */
    default String tenantColumn() {
        return null;
    }

    /**
     * 返回本投影中「无租户列」的源表集合（裸表名或 {@code schema.table} 全名，小写）。
     *
     * <p>仅当某源表在投影定义中被显式声明为无租户列时才进入此集合；默认所有源表都带租户列。
     * 路由引擎命中此集合的源表时直接落到默认非租户租户（0L），不再做租户列校验，
     * 与 {@link TenantResolver} 的全局豁免清单是并行的两种声明方式（声明跟着投影定义走更内聚）。</p>
     *
     * <p>默认实现返回空集合，保持手写旧式描述符的兼容语义；标准映射描述符会从源绑定的
     * {@code hasTenantColumn=false} 声明中收集这些表名。实现该方法的描述符应同时包含
     * 裸表名与（若适用）{@code schema.table} 全名，以支持带 schema 与不带 schema 的事件。</p>
     *
     * @return 无租户列源表集合，默认空
     */
    default Set<String> tenantlessSourceTables() {
        return Set.of();
    }

    /**
     * 判断给定事件源表是否属于无租户列源表。
     *
     * <p>默认实现基于 {@link #tenantlessSourceTables()} 做 {@code schema.table} 全名优先、
     * 裸表名兜底匹配：已携带 schema 的事件先按 {@code schema.table} 全名匹配，未命中再退裸名；
     * 未携带 schema 的事件按裸名匹配。具体描述符可 override 以使用更精确的匹配策略。</p>
     *
     * @param table  事件源表名（可含 schema 前缀）
     * @param schema 事件 schema，可为空
     * @return true 表示该源表声明为无租户列
     */
    default boolean isSourceTableTenantless(String table, String schema) {
        Set<String> tenantless = tenantlessSourceTables();
        if (tenantless.isEmpty() || table == null) {
            return false;
        }
        String bare = bareName(table).toLowerCase();
        if (schema != null && !schema.trim().isEmpty()) {
            String qualified = (schema.trim() + "." + table.trim()).toLowerCase();
            if (tenantless.contains(qualified)) {
                return true;
            }
        }
        return tenantless.contains(bare);
    }

    /**
     * 返回根级 SUPPORT 源表的「外键 → 根聚合键」反查元数据。
     *
     * <p>仅当该源表是根目标的 SUPPORT 绑定、且声明了 {@code joinTargetKeys}
     * （父表关联列与根聚合键不同名）时返回非空；其余源表（BASE、子级绑定、
     * 未声明 joinTargetKeys）返回 {@code null}。路由引擎据此在登记前把
     * SUPPORT 外键值反查成根聚合键值，使 SUPPORT 自身变更端到端生效。</p>
     *
     * <p>默认实现返回 {@code null}，保持手写旧式描述符的兼容语义；
     * 标准映射描述符会从根级 SUPPORT 绑定启动期预计算。实现该方法的描述符
     * 应同时登记裸表名与 {@code schema.table} 全名，以支持带不带 schema 的事件。</p>
     *
     * @param sourceTable 触发本次 CDC 事件的源表名（可含 schema 前缀），可空
     * @param schema      事件 schema，可空
     * @return 反查元数据；该源表不需要反查时返回 {@code null}
     */
    default SupportParentLookup supportParentLookupFor(String sourceTable, String schema) {
        return null;
    }

    /**
     * 读表名（Query schema 内的投影读表）。
     *
     * @return 读表名
     */
    String queryTable();

    /**
     * 读表业务唯一键，用于 QueryWriter 幂等覆盖写。
     *
     * @return 唯一键列名集合
     */
    Set<String> queryUniqueKeys();

    /**
     * 投影驱动来源，迁移期同一读表只有一个驱动 enabled=true。
     *
     * @return 驱动标识，默认 CDC
     */
    default String driver() {
        return "CDC";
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
}
