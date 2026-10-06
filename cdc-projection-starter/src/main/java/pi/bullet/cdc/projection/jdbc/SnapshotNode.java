package pi.bullet.cdc.projection.jdbc;

import pi.bullet.cdc.projection.mapping.ir.TargetNode;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 递归树形快照：每个节点承载一张表的数据（含扩展源合并）和子目标快照。
 *
 * <p>由 {@link AggregateJdbcSnapshotLoader} 在单个 REPEATABLE_READ 事务中递归加载。
 * 子节点以 IR 的 {@link TargetNode} 为 key，运行时不感知旧 DSL 树模型。</p>
 *
 * @author bullet
 */
public class SnapshotNode {
    /**
     * 增量单行 delta 标记（框架内部键，不进入 SQL）。
     *
     * <p>携带本标记的行表示"仅此一行参与 upsert"，Writer 必须走单行增量路径，
     * 禁止进入三路合并——三路合并按"旧有新无 → DELETE"语义会误删兄弟行。</p>
     */
    public static final String DELTA_MARKER = "__delta__";
    /**
     * 增量删除标记（框架内部键，不进入 SQL）。
     *
     * <p>携带本标记的行按唯一键删除目标读表对应行，标记行本身不是真实数据。</p>
     */
    public static final String DELETE_MARKER = "__delete__";
    /**
     * 根删除标记（框架内部键，不进入 SQL）。
     *
     * <p>携带本标记的快照表示「源库聚合头已被物理删除」，Writer 必须删除读表头行，
     * 并按外键连带清理该聚合名下的全部子行（含后代）。禁止用空 Map 隐式表达删除——
     * 空 Map 与「纯子表增量、头表不写」无法区分，会导致已删聚合的读模型永久残留。</p>
     */
    public static final String ROOT_DELETE_MARKER = "__root_delete__";
    /**
     * SUPPORT 补列标记（框架内部键，不进入 SQL）。
     *
     * <p>携带本标记的行是 SUPPORT 源变更的「纯补列」快照：只允许对已存在的读表行做
     * 列级 UPDATE，读表行不存在时直接忽略（不 INSERT 建行、不退化全量），行的创建/删除
     * 只由 BASE 源事件驱动。Loader 侧已按 BASE 目标列集合剔除冲突列，Writer 侧据此
     * 走「只 UPDATE 不 INSERT」路径。</p>
     */
    public static final String SUPPORT_PATCH_MARKER = "__support_patch__";
    /**
     * SUPPORT 补列定位器（框架内部键，不进入 SQL）。
     *
     * <p>仅当源绑定声明 {@code hasTenantColumn=false} 时由 Loader 设置，值为
     * {@code Map<定位列名, 定位值>}（通常为该绑定的 joinKey 列与其在事件中的取值）。
     * SUPPORT 补列本质是「按 joinKey 直接 UPDATE 目标行」，joinKey 全局唯一时租户维度无意义，
     * 且可避免无租户源表被赋 {@code tenant=0} 后按 tenant 查询查不到行的历史坑。</p>
     *
     * <p>Writer 侧据此把补列 UPDATE 的 WHERE 改为「仅定位列」（省略租户谓词）；
     * 定位列本身不进入 SET。无此标记时退化为兼容的 {@code tenant + 聚合键} 定位。</p>
     */
    public static final String SUPPORT_PATCH_LOCATOR = "__support_patch_locator__";
    /**
     * 本节点数据（含扩展源合并后的列）。
     */
    private final Map<String, Object> data;
    /**
     * 子目标快照，key=IR 目标节点定义，value=该目标表的所有行快照。
     */
    private final Map<TargetNode, List<SnapshotNode>> children;

    public SnapshotNode(Map<String, Object> data, Map<TargetNode, List<SnapshotNode>> children) {
        this.data = data != null ? data : Collections.emptyMap();
        this.children = children != null ? children : Collections.emptyMap();
    }

    /**
     * 获取指定子目标的行快照列表。
     */
    public List<SnapshotNode> getChildrenOf(TargetNode childTarget) {
        return children.getOrDefault(childTarget, Collections.emptyList());
    }

    /**
     * 本节点数据（含扩展源合并后的列）。
     */
    public Map<String, Object> getData() {
        return this.data;
    }

    /**
     * 子目标快照，key=IR 目标节点定义，value=该目标表的所有行快照。
     */
    public Map<TargetNode, List<SnapshotNode>> getChildren() {
        return this.children;
    }
}
