package pi.bullet.cdc.projection.spi;

import pi.bullet.cdc.projection.model.CdcRowChangeEvent;
import pi.bullet.cdc.projection.model.DirtyScope;

import java.util.Set;

/**
 * 脏范围判定 SPI，由消费方实现。
 *
 * <p>根据变更列集合返回 Scope 位图（见 {@link DirtyScope}），
 * 判定不了的一律返回 {@link DirtyScope#SCOPE_ALL}。</p>
 *
 * @author bullet
 */
public interface DirtyScopeResolver {

    /**
     * 判定变更影响范围。
     *
     * @param event          行变更事件
     * @param changedColumns 变更列集合（UPDATE 时非空，INSERT/DELETE 建议返回 ALL）
     * @return Scope 位图
     */
    int resolveDirtyScope(CdcRowChangeEvent event, Set<String> changedColumns);
}
