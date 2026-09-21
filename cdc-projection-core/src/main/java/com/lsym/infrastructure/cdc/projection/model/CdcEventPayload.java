package com.lsym.infrastructure.cdc.projection.model;

import java.io.Serializable;
import java.util.Map;

/**
 * 增量事件负载：随投影任务落库的单个行级变更。
 *
 * <p>解决「同聚合多事件单槽缓存互相覆盖」问题：每个登记事件作为一条负载追加到
 * 任务名下的事件序列（Redis List），Worker 领取后按序读出并全部应用，不再互盖。</p>
 *
 * <p>语义约定：</p>
 * <ul>
 *   <li>{@code changeType} 取值 {@code INSERT}/{@code UPDATE}/{@code DELETE}；</li>
 *   <li>{@code afterImage}：INSERT/UPDATE 的变更后全列镜像（binlog row image=FULL）；</li>
 *   <li>{@code beforeImage}：DELETE 事件承载被删除行（作为行级删除定位镜像），UPDATE 可为空。</li>
 * </ul>
 *
 * @author lsym
 */
public record CdcEventPayload(
        String table,
        String changeType,
        Map<String, Object> afterImage,
        Map<String, Object> beforeImage
) implements Serializable {

    private static final long serialVersionUID = 1L;

    /**
     * 是否为 DELETE 事件。
     */
    public boolean isDelete() {
        return "DELETE".equalsIgnoreCase(changeType);
    }

    /**
     * 定位镜像：DELETE 用 beforeImage，其余用 afterImage；均无则返回空 Map。
     */
    public Map<String, Object> locateImage() {
        if (!isDelete()) {
            return afterImage != null ? afterImage : Map.of();
        }
        return beforeImage != null ? beforeImage : Map.of();
    }
}
