package com.lsym.infrastructure.cdc.projection.mapping.dsl;

import com.lsym.infrastructure.cdc.projection.mapping.DiffMode;
import com.lsym.infrastructure.cdc.projection.mapping.ir.ColumnRule;
import com.lsym.infrastructure.cdc.projection.mapping.ir.IncrementalPolicy;
import com.lsym.infrastructure.cdc.projection.mapping.ir.IrValidator;
import com.lsym.infrastructure.cdc.projection.mapping.ir.MergePolicy;
import com.lsym.infrastructure.cdc.projection.mapping.ir.NullPolicy;
import com.lsym.infrastructure.cdc.projection.mapping.ir.ProjectionGraph;
import com.lsym.infrastructure.cdc.projection.mapping.ir.RuntimePolicy;
import com.lsym.infrastructure.cdc.projection.mapping.ir.SchemaPolicy;
import com.lsym.infrastructure.cdc.projection.mapping.ir.SourceBinding;
import com.lsym.infrastructure.cdc.projection.mapping.ir.SourceRole;
import com.lsym.infrastructure.cdc.projection.mapping.ir.TargetNode;
import com.lsym.infrastructure.cdc.projection.mapping.ir.WatermarkPolicy;
import com.lsym.infrastructure.cdc.projection.mapping.ir.WritePolicy;
import com.lsym.infrastructure.cdc.projection.mapping.transform.FieldMapping;
import com.lsym.infrastructure.cdc.projection.mapping.transform.TransformConfig;
import lombok.Getter;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

/**
 * 目标驱动的投影代码配置（与 {@link ProjectionGraph} IR 对齐的声明式前端）。
 *
 * <p>以「目标表需要什么数据、数据来自哪些源、各源如何合并、变更来了怎么处理」
 * 为中心组织配置，可完整表达 IR 的目标节点、源绑定角色、列规则与合并/增量/删除/
 * 空值/写入策略，编译为零语义损失的 {@link ProjectionGraph}。</p>
 *
 * <p>配置示例（显式调用 {@code watermark(...)} 启用水位强校验）：</p>
 * <pre>{@code
 * ProjectionDefinition definition = ProjectionDefinition.builder("ORDER_FORWARD_QUERY_V2")
 *         .watermark("applied_owner_version", "applied_revision", "applied_writer_epoch")
 *         .schema(DiffMode.VALIDATE, true, false)
 *         .target("oms_order_query", "oms_order_forward_query", t -> t
 *                 .uniqueKeyColumns("order_no")
 *                 .versionColumn("version")
 *                 .mergePolicy(MergePolicy.PRIMARY_WINS)
 *                 .base("oms_order", "oms_order", s -> s.key("order_no"))
 *                 .support("oms_order", "oms_order_forward_ext", s -> s.key("order_no"))
 *                 .column("order_no", c -> c.from("order_no"))
 *                 .childTarget("oms_order_query", "oms_order_line_forward_query", ch -> ch
 *                         .foreignKeyColumn("order_no")
 *                         .uniqueKeyColumns("source_line_no")
 *                         .base("oms_order", "oms_order_line", s -> s.key("order_no"))
 *                         .column("source_line_no", c -> c.from("source_line_no"))))
 *         .build();
 * ProjectionGraph graph = definition.toGraph();
 * }</pre>
 *
 * <p>本类是不可变配置对象，{@code build()} 完成全部结构校验并跑一次
 * {@link IrValidator}，非法配置启动期快速失败。</p>
 *
 * @author lsym
 */
public final class ProjectionDefinition {

    @Getter
    private final String projectionCode;
    private final ProjectionGraph graph;
    /**
     * -- GETTER --
     *  目标读表中不参与投影写入的列（如读表自增主键）。
     *
     * @return 排除列清单，不可变
     */
    @Getter
    private final List<String> excludeTargetColumns;

    private ProjectionDefinition(String projectionCode, ProjectionGraph graph,
                                 List<String> excludeTargetColumns) {
        this.projectionCode = projectionCode;
        this.graph = graph;
        this.excludeTargetColumns = excludeTargetColumns;
    }

    /**
     * 创建投影配置构建器。
     *
     * @param projectionCode 投影编码，全局唯一
     * @return 构建器
     */
    public static Builder builder(String projectionCode) {
        return new Builder(projectionCode);
    }

    /**
     * 返回编译后的投影图（构建期已完成，重复调用返回同一实例）。
     *
     * @return 投影图
     */
    public ProjectionGraph toGraph() {
        return graph;
    }

    // ─── 根构建器 ───

    /**
     * 投影图级构建器：声明驱动、水位、schema 策略、运行策略、目标树与依赖。
     */
    public static final class Builder {

        private final String projectionCode;
        private String driver = "CDC";
        /**
         * 读表水位三元组策略；{@code null} 表示禁用水位强校验（默认），
         * 调用 {@code watermark(...)} 即启用。
         */
        private WatermarkPolicy watermark;
        private SchemaPolicy schemaPolicy = new SchemaPolicy(DiffMode.VALIDATE, true, false);
        private RuntimePolicy runtimePolicy = new RuntimePolicy(true, true);
        private final Set<String> excludeTargetColumns = new LinkedHashSet<>();
        private TargetSpec rootTarget;

        private Builder(String projectionCode) {
            this.projectionCode = projectionCode;
        }

        /** 变更驱动标识，默认 CDC。 */
        public Builder driver(String driver) {
            this.driver = driver;
            return this;
        }

        /**
         * 启用水位强校验（默认列名 {@code applied_owner_version / applied_revision /
         * applied_writer_epoch}）。三个水位列共同构成写入幂等与旧写拒绝的依据。
         *
         * <p>水位强校验<b>默认关闭</b>：不调用本方法（或三参重载）时，写入路径
         * 不做水位锁读与 CAS 比较，也不写水位列，目标读表无需建这三个列。</p>
         */
        public Builder watermark() {
            this.watermark = new WatermarkPolicy(
                    "applied_owner_version", "applied_revision", "applied_writer_epoch");
            return this;
        }

        /**
         * 启用水位强校验并指定读表水位列名。语义同无参重载，
         * 适用于读表使用了自定义水位列名的场景。
         *
         * <p><b>支持部分配置</b>：配置了哪些列就只用哪些列做强校验，
         * 传 {@code null}（或空白）表示该列不校验、不锁读、不写入；
         * 至少要配置一列，否则构建投影时抛 {@link IllegalArgumentException}。
         * CAS 比较按 {@code (writerEpoch, revision, ownerVersion)} 固定优先序
         * 对已配置列逐维度字典序比较。</p>
         */
        public Builder watermark(String ownerVersionColumn, String revisionColumn, String writerEpochColumn) {
            this.watermark = new WatermarkPolicy(ownerVersionColumn, revisionColumn, writerEpochColumn);
            return this;
        }

        /** 启动期 schema 校验策略。 */
        public Builder schema(DiffMode diffMode, boolean fingerprintEnabled, boolean refreshEndpointEnabled) {
            this.schemaPolicy = new SchemaPolicy(diffMode, fingerprintEnabled, refreshEndpointEnabled);
            return this;
        }

        /** 运行时策略：是否启用增量、是否启用重建。 */
        public Builder runtime(boolean enableIncremental, boolean enableRebuild) {
            this.runtimePolicy = new RuntimePolicy(enableIncremental, enableRebuild);
            return this;
        }

        /** 声明不参与投影写入的目标读表列。 */
        public Builder excludeTargetColumns(String... columns) {
            for (String column : columns) {
                excludeTargetColumns.add(column);
            }
            return this;
        }

        /** 声明一个独立目标读表；目标内部仍可通过 child 递归声明子目标。 */
        public Builder target(String schema, String table, Consumer<TargetBuilder> customizer) {
            TargetBuilder targetBuilder = new TargetBuilder(schema, table);
            customizer.accept(targetBuilder);
            if (rootTarget != null) {
                throw new IllegalStateException("投影定义只能声明一个根目标");
            }
            rootTarget = targetBuilder.spec;
            return this;
        }

        /**
         * 构建不可变投影配置：执行全部结构校验并编译为投影图。
         *
         * @return 投影配置
         * @throws IllegalStateException 校验失败时聚合抛出全部错误
         */
        public ProjectionDefinition build() {
            List<String> errors = new ArrayList<>();
            if (projectionCode == null || projectionCode.isBlank()) {
                errors.add("投影编码不能为空");
            }
            if (rootTarget == null) {
                errors.add("至少需要声明一个目标表: target(schema, table, ...)");
            }
            TargetNode root = rootTarget == null ? null : rootTarget.validateAndBuild(errors, true,
                    List.copyOf(excludeTargetColumns));

            if (!errors.isEmpty()) {
                throw new IllegalStateException("投影配置校验失败 [" + projectionCode + "]:\n  - "
                        + String.join("\n  - ", errors));
            }

            ProjectionGraph graph = new ProjectionGraph(
                    projectionCode, driver, watermark, schemaPolicy,
                    root, runtimePolicy);

            List<String> irErrors = IrValidator.validate(graph);
            if (!irErrors.isEmpty()) {
                throw new IllegalStateException("投影配置 IR 校验失败 [" + projectionCode + "]:\n  - "
                        + String.join("\n  - ", irErrors));
            }
            return new ProjectionDefinition(projectionCode, graph, List.copyOf(excludeTargetColumns));
        }

    }

    // ─── 目标节点构建器 ───

    /**
     * 目标表构建器：声明目标读表结构、源绑定、列规则与子目标。
     */
    public static final class TargetBuilder {

        private final TargetSpec spec;

        private TargetBuilder(String schema, String table) {
            this.spec = new TargetSpec(schema, table);
        }

        /** 目标读表主键列，缺省取 uniqueKeyColumns 首列。 */
        public TargetBuilder primaryKey(String primaryKey) {
            spec.primaryKey = primaryKey;
            return this;
        }

        /** 目标读表唯一键列（CAS 定位行）。 */
        public TargetBuilder uniqueKeyColumns(String... columns) {
            spec.uniqueKeyColumns = List.of(columns);
            return this;
        }

        /** 子目标关联父目标的外键列；根目标不声明。 */
        public TargetBuilder foreignKeyColumn(String foreignKeyColumn) {
            spec.foreignKeyColumn = foreignKeyColumn;
            return this;
        }

        /** 租户列，默认 tenant_id。 */
        public TargetBuilder tenantColumn(String tenantColumn) {
            spec.tenantColumn = tenantColumn;
            return this;
        }

        /** 源表版本列（版本复核用）。 */
        public TargetBuilder versionColumn(String versionColumn) {
            spec.versionColumn = versionColumn;
            return this;
        }

        /** 多源同名列合并策略，默认 PRIMARY_WINS。 */
        public TargetBuilder mergePolicy(MergePolicy mergePolicy) {
            spec.mergePolicy = mergePolicy;
            return this;
        }

        /** 增量事件处理策略，默认 UPSERT_ROW。 */
        public TargetBuilder incrementalPolicy(IncrementalPolicy incrementalPolicy) {
            spec.incrementalPolicy = incrementalPolicy;
            return this;
        }

        public TargetBuilder base(String schema, String table, Consumer<SourceBindingBuilder> customizer) {
            return addBinding(SourceRole.BASE, schema, table, customizer);
        }

        public TargetBuilder support(String schema, String table, Consumer<SourceBindingBuilder> customizer) {
            return addBinding(SourceRole.SUPPORT, schema, table, customizer);
        }

        /** 声明一列的生成规则。 */
        public TargetBuilder column(String targetColumn, Consumer<ColumnBuilder> customizer) {
            ColumnBuilder columnBuilder = new ColumnBuilder(targetColumn);
            customizer.accept(columnBuilder);
            spec.columns.add(columnBuilder.spec);
            return this;
        }

        public TargetBuilder childTarget(String schema, String table, Consumer<TargetBuilder> customizer) {
            TargetBuilder childBuilder = new TargetBuilder(schema, table);
            customizer.accept(childBuilder);
            spec.children.add(childBuilder.spec);
            return this;
        }

        private TargetBuilder addBinding(SourceRole role, String schema, String table,
                                         Consumer<SourceBindingBuilder> customizer) {
            SourceBindingBuilder bindingBuilder = new SourceBindingBuilder(role, schema, table);
            customizer.accept(bindingBuilder);
            spec.bindings.add(bindingBuilder.spec);
            return this;
        }
    }

    // ─── 源绑定构建器 ───

    /**
     * 源绑定构建器：声明一张源表以什么角色参与当前目标表。
     */
    public static final class SourceBindingBuilder {

        private final BindingSpec spec;

        private SourceBindingBuilder(SourceRole role, String schema, String table) {
            this.spec = new BindingSpec(role, schema, table);
        }

        /**
         * 本源表侧关联列（必填）。
         *
         * <p>BASE 绑定通常是根聚合键列；SUPPORT 绑定是它自己关联父表的那一列。
         * 回读源库时按 {@code WHERE <key列> = <关联值>} 定位本源表行。</p>
         */
        public SourceBindingBuilder key(String joinColumn) {
            spec.joinColumn = joinColumn;
            return this;
        }

        /**
         * 父表侧关联列（可选）。
         *
         * <p><b>不声明</b>：沿用「聚合键值透传」模型——以根聚合键的值匹配本源表
         * {@link #key(String)} 列，要求本源表该列的值恒等于根聚合键值。</p>
         *
         * <p><b>声明后</b>：改为以<b>父表行</b>在本列上的值匹配本源表 {@link #key(String)} 列，
         * 用于父表关联列与聚合键不同名的场景（如父表按 {@code fulfillment_no} 列关联
         * 履约扩展表，而根聚合键是 {@code delivery_order_no}）。此时本源表 key 列的
         * 取值无需与聚合键相同。</p>
         *
         * <p>一个父表关联列值可能命中多个父行（1:N）：回读本源表按单值匹配仍成立，
         * SUPPORT 源表自身变更会按全部命中父行扇出登记。</p>
         */
        public SourceBindingBuilder parentKey(String parentJoinColumn) {
            spec.parentJoinColumn = parentJoinColumn;
            return this;
        }

        /**
         * 本源表租户列名；不声明时继承所在目标节点的 {@code tenantColumn}（默认 tenant_id）。
         *
         * <p>源库回读按本列拼接租户谓词。</p>
         */
        public SourceBindingBuilder tenantColumn(String tenantColumn) {
            spec.tenantColumn = tenantColumn;
            return this;
        }

        /**
         * 声明本源表无租户列（共享表/配置表/参照表）。
         *
         * <p>源库回读不拼接租户谓词，仅按业务键定位——<b>业务键必须全局唯一</b>，
         * 否则会命中多行甚至跨租户串数据。路由期落到默认租户 0L。</p>
         */
        public SourceBindingBuilder noTenantColumn() {
            spec.tenantColumn = "";
            return this;
        }

        /** 多覆盖源合并优先级（数值小者先合并）。 */
        public SourceBindingBuilder priority(int priority) {
            spec.priority = priority;
            spec.prioritySet = true;
            return this;
        }

        /** 合并时排除的源列。 */
        public SourceBindingBuilder excludeColumns(String... columns) {
            spec.excludeColumns = List.of(columns);
            return this;
        }


    }

    // ─── 列规则构建器 ───

    /**
     * 列规则构建器：声明一列从哪个源列、经什么转换链生成，以及空值/写入策略。
     */
    public static final class ColumnBuilder {

        private final ColumnSpec spec;

        private ColumnBuilder(String targetColumn) {
            this.spec = new ColumnSpec(targetColumn);
        }

        /** 源列名；缺省为与目标列同名直通。 */
        public ColumnBuilder from(String sourceColumn) {
            spec.sourceColumn = sourceColumn;
            return this;
        }

        /** 显式指定取值来源的源绑定表名（全名或裸名）；缺省取主源。 */
        public ColumnBuilder binding(String sourceTable) {
            spec.sourceBinding = sourceTable;
            return this;
        }

        /** 空值策略，默认 KEEP。 */
        public ColumnBuilder nullPolicy(NullPolicy nullPolicy) {
            spec.nullPolicy = nullPolicy;
            return this;
        }

        /** 写入策略，默认 WRITE。 */
        public ColumnBuilder writePolicy(WritePolicy writePolicy) {
            spec.writePolicy = writePolicy;
            return this;
        }

        /** 只读列（不参与写入）的快捷声明。 */
        public ColumnBuilder readOnly() {
            spec.writePolicy = WritePolicy.READ_ONLY;
            return this;
        }

        /** 多规则冲突时的优先级。 */
        public ColumnBuilder precedence(int precedence) {
            spec.precedence = precedence;
            return this;
        }

        /** 枚举映射转换。 */
        public ColumnBuilder enumTransform(Map<String, String> mapping) {
            return enumTransform(mapping, null);
        }

        /** 枚举映射转换（含默认值）。 */
        public ColumnBuilder enumTransform(Map<String, String> mapping, String defaultValue) {
            Map<String, Object> params = new LinkedHashMap<>();
            params.put("mapping", mapping);
            if (defaultValue != null) {
                params.put("default", defaultValue);
            }
            return transform("enum", params);
        }

        /** 空值兜底转换。 */
        public ColumnBuilder coalesce(String... sources) {
            Map<String, Object> params = new LinkedHashMap<>();
            params.put("sources", List.of(sources));
            return transform("coalesce", params);
        }

        /** SpEL 表达式转换。 */
        public ColumnBuilder spel(String expression) {
            Map<String, Object> params = new LinkedHashMap<>();
            params.put("expression", expression);
            return transform("spel", params);
        }

        /** SQL 聚合转换。 */
        public ColumnBuilder aggregate(String function, String sourceQueryTable, String foreignKeyColumn) {
            Map<String, Object> params = new LinkedHashMap<>();
            params.put("function", function);
            params.put("source-query-table", sourceQueryTable);
            params.put("source-foreign-key-column", foreignKeyColumn);
            return transform("aggregate", params);
        }

        /** 自定义类型转换（原样透传参数）。 */
        public ColumnBuilder transform(String type, Map<String, Object> params) {
            spec.transformChain.add(new FieldMapping.TransformStep(new TransformConfig(type, params)));
            return this;
        }
    }

    // ─── 内部规格与校验 ───

    private static final class TargetSpec {

        private final String schema;
        private final String table;
        private String primaryKey;
        private List<String> uniqueKeyColumns = List.of();
        private String foreignKeyColumn = "";
        private String tenantColumn = "tenant_id";
        private String versionColumn;
        private MergePolicy mergePolicy = MergePolicy.PRIMARY_WINS;
        private IncrementalPolicy incrementalPolicy = IncrementalPolicy.UPSERT_ROW;
        private final List<BindingSpec> bindings = new ArrayList<>();
        private final List<ColumnSpec> columns = new ArrayList<>();
        private final List<TargetSpec> children = new ArrayList<>();

        private TargetSpec(String schema, String table) {
            this.schema = schema;
            this.table = table;
        }

        private TargetNode validateAndBuild(List<String> errors, boolean isRoot) {
            return validateAndBuild(errors, isRoot, List.of());
        }

        private TargetNode validateAndBuild(List<String> errors, boolean isRoot,
                                            List<String> excludedTargetColumns) {
            String path = "目标表 " + qualifiedName();

            if (table == null || table.isBlank()) {
                errors.add(path + " 表名不能为空");
            }
            if (bindings.isEmpty()) {
                errors.add(path + " 至少需要一个 BASE 源绑定");
            }

            if (primaryKey == null || primaryKey.isBlank()) {
                primaryKey = uniqueKeyColumns.isEmpty() ? null : uniqueKeyColumns.get(0);
            }
            if (uniqueKeyColumns.isEmpty() && primaryKey != null && !primaryKey.isBlank()) {
                uniqueKeyColumns = List.of(primaryKey);
            }
            if (primaryKey == null || primaryKey.isBlank()) {
                errors.add(path + " 缺少主键: 请声明 primaryKey 或 uniqueKeyColumns");
            }

            validateBindings(errors, path, isRoot);
            validateColumns(errors, path);

            if (!isRoot && (foreignKeyColumn == null || foreignKeyColumn.isBlank())) {
                foreignKeyColumn = defaultForeignKey();
            }

            List<TargetNode> childNodes = new ArrayList<>();
            for (TargetSpec child : children) {
                childNodes.add(child.validateAndBuild(errors, false, List.of()));
                if (child.foreignKeyColumn == null || child.foreignKeyColumn.isBlank()) {
                    errors.add("目标表 " + child.qualifiedName() + " 缺少外键列 foreignKeyColumn");
                }
            }

            return new TargetNode(
                    schema, table, primaryKey, uniqueKeyColumns,
                    foreignKeyColumn, tenantColumn, versionColumn,
                    buildBindings(), buildColumnRules(), isRoot ? excludedTargetColumns : List.of(), childNodes,
                    mergePolicy, incrementalPolicy);
        }

        private String qualifiedName() {
            if (schema == null || schema.isBlank()) {
                return String.valueOf(table);
            }
            return schema + "." + table;
        }

        private void validateBindings(List<String> errors, String path, boolean isRoot) {
            long baseCount = bindings.stream().filter(b -> b.role == SourceRole.BASE).count();
            if (baseCount != 1) {
                errors.add(path + " 必须恰好有一个 BASE 源绑定，当前 " + baseCount + " 个");
            }
            Set<String> seen = new LinkedHashSet<>();
            for (BindingSpec binding : bindings) {
                if (binding.table == null || binding.table.isBlank()) {
                    errors.add(path + " 存在表名为空的源绑定");
                }
                if (binding.joinColumn == null || binding.joinColumn.isBlank()) {
                    errors.add(path + " 源绑定 " + binding.table + " 缺少关联列 key(...)");
                }
                String key = binding.table + "#" + binding.role;
                if (!seen.add(key)) {
                    errors.add(path + " 源绑定重复: 表 " + binding.table + " 角色 " + binding.role);
                }
            }
        }

        private void validateColumns(List<String> errors, String path) {
            Set<String> seenColumns = new LinkedHashSet<>();
            for (ColumnSpec column : columns) {
                if (column.targetColumn == null || column.targetColumn.isBlank()) {
                    errors.add(path + " 存在目标列名为空的列规则");
                    continue;
                }
                if (!seenColumns.add(column.targetColumn.toLowerCase(Locale.ROOT))) {
                    errors.add(path + " 列规则重复: " + column.targetColumn);
                }
                if (column.sourceBinding != null && !matchesBinding(column.sourceBinding)) {
                    errors.add(path + " 列 " + column.targetColumn
                            + " 声明的源绑定不存在: " + column.sourceBinding);
                }
            }
        }

        private boolean matchesBinding(String declared) {
            for (BindingSpec binding : bindings) {
                if (declared.equals(binding.table)) {
                    return true;
                }
                if (binding.schema != null && !binding.schema.isBlank()
                        && declared.equals(binding.schema + "." + binding.table)) {
                    return true;
                }
            }
            return false;
        }

        private String defaultForeignKey() {
            for (BindingSpec binding : bindings) {
                if (binding.role == SourceRole.BASE
                        && binding.joinColumn != null && !binding.joinColumn.isBlank()) {
                    return binding.joinColumn;
                }
            }
            return "";
        }

        private List<SourceBinding> buildBindings() {
            int supportSequence = 0;
            List<SourceBinding> result = new ArrayList<>(bindings.size());
            for (BindingSpec binding : bindings) {
                int priority = binding.prioritySet
                        ? binding.priority
                        : (binding.role == SourceRole.SUPPORT ? ++supportSequence : 0);
                // 未声明租户列时继承所在目标节点的租户列名；"" 表示显式声明无租户列
                String tenantColumn = binding.tenantColumn != null
                        ? binding.tenantColumn
                        : this.tenantColumn;
                result.add(new SourceBinding(
                        SourceBinding.stableId(binding.schema, binding.table, binding.role, binding.joinColumn),
                        binding.schema, binding.table, binding.role,
                        binding.joinColumn, binding.parentJoinColumn, tenantColumn,
                        priority, binding.excludeColumns));
            }
            return result;
        }

        private List<ColumnRule> buildColumnRules() {
            List<ColumnRule> rules = new ArrayList<>(columns.size());
            for (ColumnSpec column : columns) {
                String sourceColumn = column.sourceColumn != null ? column.sourceColumn : column.targetColumn;
                rules.add(new ColumnRule(
                        column.targetColumn, sourceColumn, column.sourceBinding,
                        column.transformChain, column.nullPolicy, column.precedence, column.writePolicy));
            }
            return rules;
        }
    }

    private static final class BindingSpec {

        private final SourceRole role;
        private final String schema;
        private final String table;
        private String joinColumn;
        private String parentJoinColumn;
        /** null = 未声明（继承父目标节点），"" = 显式声明无租户列，其它 = 本源表租户列名 */
        private String tenantColumn;
        private int priority;
        private boolean prioritySet;
        private List<String> excludeColumns = List.of();

        private BindingSpec(SourceRole role, String schema, String table) {
            this.role = role;
            this.schema = schema;
            this.table = table;
        }
    }

    private static final class ColumnSpec {

        private final String targetColumn;
        private String sourceColumn;
        private String sourceBinding;
        private final List<FieldMapping.TransformStep> transformChain = new ArrayList<>();
        private NullPolicy nullPolicy = NullPolicy.KEEP;
        private int precedence;
        private WritePolicy writePolicy = WritePolicy.WRITE;

        private ColumnSpec(String targetColumn) {
            this.targetColumn = targetColumn;
        }
    }
}
