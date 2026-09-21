package com.lsym.infrastructure.cdc.projection.mapping.ir;

/**
 * 目标列遇到 null 源值时的处理方式。默认 {@link #KEEP}。
 */
public enum NullPolicy {
    /** 保持源值：null 就写 null，读表列忠实反映源数据。 */
    KEEP,
    /** null 时跳过该列写入，保留读表现值。 */
    SKIP,
    /** null 时写入配置的默认值。 */
    DEFAULT
}
