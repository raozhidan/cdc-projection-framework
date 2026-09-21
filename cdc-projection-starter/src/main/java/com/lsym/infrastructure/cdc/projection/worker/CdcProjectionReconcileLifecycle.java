package com.lsym.infrastructure.cdc.projection.worker;

import com.lsym.infrastructure.cdc.projection.runtime.ReconcileScanner;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.List;

/**
 * 对账扫描器生命周期持有器。
 *
 * <p>把各投影的 {@link ReconcileScanner} 收敛为一个 Spring 生命周期 Bean，
 * 通过 {@code initMethod="start"} / {@code destroyMethod="stop"} 统一启停，
 * 避免为每个投影单独注册 Bean 定义。</p>
 *
 * <p>扫描器列表为空时启停均为空操作——对账是可选能力，
 * 消费方未提供候选提供者时不应产生任何副作用。</p>
 *
 * @author lsym
 */
public class CdcProjectionReconcileLifecycle {

    /**
     * 日志对象
     */
    private static final Logger log = LoggerFactory.getLogger(CdcProjectionReconcileLifecycle.class);

    /**
     * 各投影的对账扫描器
     */
    private final List<ReconcileScanner> scanners;

    /**
     * 是否已启动
     */
    private volatile boolean started;

    /**
     * 构造生命周期持有器。
     *
     * @param scanners 各投影对账扫描器列表，可为空
     */
    public CdcProjectionReconcileLifecycle(List<ReconcileScanner> scanners) {
        this.scanners = scanners == null ? Collections.emptyList() : List.copyOf(scanners);
    }

    /**
     * 启动全部对账扫描器。幂等。
     */
    public void start() {
        if (started) {
            return;
        }
        started = true;
        for (ReconcileScanner scanner : scanners) {
            scanner.start();
        }
        log.info( "CDC 投影对账生命周期启动完成, 扫描器数: {}", scanners.size());
    }

    /**
     * 停止全部对账扫描器。幂等。
     */
    public void stop() {
        if (!started) {
            return;
        }
        started = false;
        for (ReconcileScanner scanner : scanners) {
            scanner.stop();
        }
        log.info( "CDC 投影对账生命周期停止完成, 扫描器数: {}", scanners.size());
    }

    /**
     * 获取对账扫描器数量（运维与测试用）。
     *
     * @return 扫描器数量
     */
    public int size() {
        return scanners.size();
    }
}
