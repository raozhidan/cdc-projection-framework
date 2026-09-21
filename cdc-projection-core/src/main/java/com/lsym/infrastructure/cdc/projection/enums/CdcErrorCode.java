package com.lsym.infrastructure.cdc.projection.enums;

/**
 * CDC 投影错误码契约。
 *
 * <p>只承载「错误码目录」的读取语义：编码、消息模板与模型标识。框架不依赖外部业务异常体系，
 * 需要中断流程时直接抛出运行时异常（如
 * {@link com.lsym.infrastructure.cdc.projection.runtime.CdcProjectionRegisterException}）。</p>
 *
 * @author lsym
 */
public interface CdcErrorCode {

    /**
     * 获取错误码。
     *
     * @return 错误码
     */
    Integer getCode();

    /**
     * 获取错误消息模板（{@code {}} 为占位符）。
     *
     * @return 消息模板
     */
    String getMessage();

    /**
     * 获取模型标识。
     *
     * @return 模型标识
     */
    String getModel();
}
