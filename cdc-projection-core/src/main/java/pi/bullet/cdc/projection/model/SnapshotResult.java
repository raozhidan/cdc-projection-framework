package pi.bullet.cdc.projection.model;

import java.util.Optional;

/**
 * SnapshotLoader 一致快照回读结果。
 *
 * @param <P> 投影快照类型
 * @author bullet
 */
public class SnapshotResult<P> {
    /**
     * 回读结果状态
     */
    private final SnapshotOutcome outcome;
    /**
     * 一致快照对象（READY 时非空）
     */
    private final P snapshot;
    /**
     * 读取到的 Owner Version（READY 时非空）
     */
    private final Long ownerVersion;

    /**
     * 获取一致快照。
     *
     * @return 快照对象，非 READY 时为空
     */
    public Optional<P> snapshot() {
        return Optional.ofNullable(snapshot);
    }

    /**
     * Creates a new {@code SnapshotResult} instance.
     *
     * @param outcome 回读结果状态
     * @param snapshot 一致快照对象（READY 时非空）
     * @param ownerVersion 读取到的 Owner Version（READY 时非空）
     */
    SnapshotResult(final SnapshotOutcome outcome, final P snapshot, final Long ownerVersion) {
        this.outcome = outcome;
        this.snapshot = snapshot;
        this.ownerVersion = ownerVersion;
    }

    public static class SnapshotResultBuilder<P> {
        private SnapshotOutcome outcome;
        private P snapshot;
        private Long ownerVersion;

        SnapshotResultBuilder() {
        }

        /**
         * 回读结果状态
         * @return {@code this}.
         */
        public SnapshotResult.SnapshotResultBuilder<P> outcome(final SnapshotOutcome outcome) {
            this.outcome = outcome;
            return this;
        }

        /**
         * 一致快照对象（READY 时非空）
         * @return {@code this}.
         */
        public SnapshotResult.SnapshotResultBuilder<P> snapshot(final P snapshot) {
            this.snapshot = snapshot;
            return this;
        }

        /**
         * 读取到的 Owner Version（READY 时非空）
         * @return {@code this}.
         */
        public SnapshotResult.SnapshotResultBuilder<P> ownerVersion(final Long ownerVersion) {
            this.ownerVersion = ownerVersion;
            return this;
        }

        public SnapshotResult<P> build() {
            return new SnapshotResult<P>(this.outcome, this.snapshot, this.ownerVersion);
        }

        @Override
        public String toString() {
            return "SnapshotResult.SnapshotResultBuilder(outcome=" + this.outcome + ", snapshot=" + this.snapshot + ", ownerVersion=" + this.ownerVersion + ")";
        }
    }

    public static <P> SnapshotResult.SnapshotResultBuilder<P> builder() {
        return new SnapshotResult.SnapshotResultBuilder<P>();
    }

    /**
     * 回读结果状态
     */
    public SnapshotOutcome getOutcome() {
        return this.outcome;
    }

    /**
     * 一致快照对象（READY 时非空）
     */
    public P getSnapshot() {
        return this.snapshot;
    }

    /**
     * 读取到的 Owner Version（READY 时非空）
     */
    public Long getOwnerVersion() {
        return this.ownerVersion;
    }

    @Override
    public String toString() {
        return "SnapshotResult(outcome=" + this.getOutcome() + ", snapshot=" + this.getSnapshot() + ", ownerVersion=" + this.getOwnerVersion() + ")";
    }
}
