package com.lsym.infrastructure.cdc.projection.enums;

/**
 * Binlog 行变更类型。
 *
 * @author lsym
 */
public enum ChangeType {

    /**
     * 新增行
     */
    INSERT,
    /**
     * 更新行
     */
    UPDATE,
    /**
     * 删除行
     */
    DELETE
}
