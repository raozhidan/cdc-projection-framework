package com.lsym.infrastructure.cdc.projection.runtime;

/**
 * 投影任务登记深度失败异常。
 *
 * <p>由 {@link ProjectionRegistrar} 在登记重试耗尽后抛出，消费端捕获后
 * 返回 MQ 重投（FAILURE），避免存储层抖动导致的 CDC 事件静默丢失。</p>
 *
 * @author lsym
 */
public class CdcProjectionRegisterException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public CdcProjectionRegisterException(String message) {
        super(message);
    }

    public CdcProjectionRegisterException(String message, Throwable cause) {
        super(message, cause);
    }
}
