package com.lsym.infrastructure.cdc.projection.spi;

import com.lsym.infrastructure.cdc.projection.mapping.ir.ProjectionGraph;
import com.lsym.infrastructure.cdc.projection.mapping.ir.SourceBinding;
import com.lsym.infrastructure.cdc.projection.mapping.ir.TargetNode;

import java.util.List;
import java.util.Map;

/**
 * CDC 增量事件到目标节点的路由 SPI。
 *
 * <p>当变更事件到达 Loader 时，本接口决定该事件影响哪些目标节点、
 * 以什么动作处理（upsert/delete/rebuild/ignore）。</p>
 *
 * <p>默认实现按 {@link SourceBinding#role()} 和目标层级路由：BASE 变更按节点位置
 * upsert（根行或子行）；SUPPORT 变更合并补列；删除事件中 BASE 删行、
 * SUPPORT 退化为全量重算以清空缺失列。消费方可覆盖为自定义路由，
 * 例如多源一表场景中按业务规则决定不触发某些目标的重建。</p>
 *
 * <p>消费方通过 Spring Bean 注册，Loader 按 {@code projectionCode} 匹配。
 * 未注册时使用默认 {@link DefaultIncrementalRouter}。</p>
 *
 * @author lsym
 */
public interface IncrementalRouter {

    /**
     * 路由变更事件到目标节点和动作。
     *
     * @param projectionCode  投影编码
     * @param changedTable    变更源表名
     * @param afterImage       变更后行数据（DELETE 时为 beforeImage）
     * @param isDelete        是否删除事件
     * @param graph           投影图
     * @return 路由结果清单，空清单表示该事件不影响任何目标（退化全量）
     */
    List<IncrementalRoute> route(String projectionCode,
                                   String changedTable,
                                   Map<String, Object> afterImage,
                                   boolean isDelete,
                                   ProjectionGraph graph);

    /**
     * 声明本路由器服务的投影编码。
     *
     * @return 投影编码，null 表示服务全部投影
     */
    default String projectionCode() {
        return null;
    }

    /**
     * 单条路由结果。
     *
     * @param target  命中的目标节点
     * @param binding 命中的源绑定
     * @param action  处理动作
     */
    record IncrementalRoute(TargetNode target,
                             SourceBinding binding,
                             IncrementalAction action) {
    }

    /**
     * 增量处理动作。
     */
    enum IncrementalAction {
        /** 主源变更 → upsert 目标根行。 */
        UPSERT_ROOT,
        /** 覆盖源变更 → 合并扩展列到目标根行。 */
        MERGE_SUPPORT_ROOT,
        /** 集合源变更 → 单行 delta upsert 子目标行。 */
        UPSERT_CHILD_ROW,
        /** 子目标覆盖源变更 → 合并扩展列到子目标行。 */
        MERGE_SUPPORT_CHILD,
        /** 删除事件 → 删除目标行。 */
        DELETE_ROW,
        /** 退化全量重建。 */
        DEGRADE_FULL,
        /** 忽略该事件。 */
        IGNORE
    }
}
