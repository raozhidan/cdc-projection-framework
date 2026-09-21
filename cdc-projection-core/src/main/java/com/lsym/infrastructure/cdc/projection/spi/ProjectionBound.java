package com.lsym.infrastructure.cdc.projection.spi;

/**
 * 投影绑定标记 SPI，声明一个 SPI 实现服务于哪个投影编码。
 *
 * <p>纯附加接口，用于让 Worker 装配把 {@link SnapshotLoader} 与 {@link QueryWriter}
 * 精确路由到对应投影，而不是把同一个 Bean 交给所有投影。</p>
 *
 * <p><b>兼容性</b>：既有手写的 {@link SnapshotLoader} / {@link QueryWriter} 实现不实现本接口，
 * 装配时落入「唯一未绑定 Bean」兜底路径，行为与本接口引入前完全一致。
 * 仅当同一进程内存在多个投影时，才必须实现本接口以避免路由到错误的实现。</p>
 *
 * @author lsym
 */
public interface ProjectionBound {

    /**
     * 本实现所服务的投影编码，必须与对应 {@link ProjectionDescriptor#projectionCode()} 相同。
     *
     * @return 投影编码
     */
    String getProjectionCode();
}
