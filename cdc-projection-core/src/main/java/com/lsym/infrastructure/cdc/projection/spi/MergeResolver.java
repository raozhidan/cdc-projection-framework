package com.lsym.infrastructure.cdc.projection.spi;

import com.lsym.infrastructure.cdc.projection.mapping.ir.MergePolicy;
import com.lsym.infrastructure.cdc.projection.mapping.ir.SourceBinding;
import com.lsym.infrastructure.cdc.projection.mapping.ir.TargetNode;

/**
 * 多源列冲突自定义合并器 SPI。
 *
 * <p>当目标节点的 {@link MergePolicy} 为 {@link MergePolicy#CUSTOM} 时，
 * Loader 会对每个同名列冲突调用本接口，由消费方决定最终写入值。</p>
 *
 * <p>消费方通过 Spring Bean 注册，Loader 按 {@code projectionCode} 匹配。
 * 未注册时 {@code CUSTOM} 降级为跳过（等同 {@link MergePolicy#PRIMARY_WINS}）。</p>
 *
 * @author lsym
 */
public interface MergeResolver {

    /**
     * 解决主源与覆盖源的同名列冲突。
     *
     * @param projectionCode  投影编码
     * @param targetColumn    冲突列名
     * @param primaryValue    主源当前值
     * @param overlayValue    覆盖源值
     * @param baseBinding     BASE 源绑定
     * @param overlayBinding  覆盖源绑定
     * @param target         目标节点
     * @return 最终写入值；返回 null 表示不写入该列
     */
    Object resolveConflict(String projectionCode,
                           String targetColumn,
                           Object primaryValue,
                           Object overlayValue,
                           SourceBinding baseBinding,
                           SourceBinding overlayBinding,
                           TargetNode target);

    /**
     * 声明本合并器服务的投影编码。
     *
     * @return 投影编码，null 表示服务全部投影
     */
    default String projectionCode() {
        return null;
    }
}
