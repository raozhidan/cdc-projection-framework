package pi.bullet.cdc.projection.runtime;

/**
 * 对账扫描运行参数。
 *
 * <p>只承载运行时数值参数，不依赖 Spring 与任何具体存储实现。
 * 对账是「兜底自愈」路径，默认节奏刻意放慢：首次延迟 1 分钟、周期 30 秒、单轮登记上限 500，
 * 避免启动高峰或大面积差异时把 Worker 打满。</p>
 *
 * @author bullet
 */
public class ReconcileOptions {
    /**
     * 首次扫描延迟（毫秒），默认 60000。避免与启动期自重算争抢资源
     */
    private final long initialDelayMillis;
    /**
     * 扫描周期（毫秒），默认 30000
     */
    private final long scanIntervalMillis;
    /**
     * 单批从 {@code ReconcileCandidateProvider} 拉取的候选数，默认 200
     */
    private final int batchSize;
    /**
     * 单轮最多登记的全量重算任务数，默认 500。
     *
     * <p>达到上限时本轮提前结束且<b>不推进游标</b>，剩余候选留待下一轮继续检查，
     * 保证不会因预算耗尽而跳过候选。</p>
     */
    private final int maxRegistrationsPerRound;

    /**
     * 获取组件默认运行参数。
     *
     * @return 默认参数
     */
    public static ReconcileOptions defaults() {
        return ReconcileOptions.builder().build();
    }

    private static long $default$initialDelayMillis() {
        return 60000L;
    }

    private static long $default$scanIntervalMillis() {
        return 30000L;
    }

    private static int $default$batchSize() {
        return 200;
    }

    private static int $default$maxRegistrationsPerRound() {
        return 500;
    }

    /**
     * Creates a new {@code ReconcileOptions} instance.
     *
     * @param initialDelayMillis 首次扫描延迟（毫秒），默认 60000。避免与启动期自重算争抢资源
     * @param scanIntervalMillis 扫描周期（毫秒），默认 30000
     * @param batchSize 单批从 {@code ReconcileCandidateProvider} 拉取的候选数，默认 200
     * @param maxRegistrationsPerRound 单轮最多登记的全量重算任务数，默认 500。
     *
     * <p>达到上限时本轮提前结束且<b>不推进游标</b>，剩余候选留待下一轮继续检查，
     * 保证不会因预算耗尽而跳过候选。</p>
     */
    ReconcileOptions(final long initialDelayMillis, final long scanIntervalMillis, final int batchSize, final int maxRegistrationsPerRound) {
        this.initialDelayMillis = initialDelayMillis;
        this.scanIntervalMillis = scanIntervalMillis;
        this.batchSize = batchSize;
        this.maxRegistrationsPerRound = maxRegistrationsPerRound;
    }

    public static class ReconcileOptionsBuilder {
        private boolean initialDelayMillis$set;
        private long initialDelayMillis$value;
        private boolean scanIntervalMillis$set;
        private long scanIntervalMillis$value;
        private boolean batchSize$set;
        private int batchSize$value;
        private boolean maxRegistrationsPerRound$set;
        private int maxRegistrationsPerRound$value;

        ReconcileOptionsBuilder() {
        }

        /**
         * 首次扫描延迟（毫秒），默认 60000。避免与启动期自重算争抢资源
         * @return {@code this}.
         */
        public ReconcileOptions.ReconcileOptionsBuilder initialDelayMillis(final long initialDelayMillis) {
            this.initialDelayMillis$value = initialDelayMillis;
            initialDelayMillis$set = true;
            return this;
        }

        /**
         * 扫描周期（毫秒），默认 30000
         * @return {@code this}.
         */
        public ReconcileOptions.ReconcileOptionsBuilder scanIntervalMillis(final long scanIntervalMillis) {
            this.scanIntervalMillis$value = scanIntervalMillis;
            scanIntervalMillis$set = true;
            return this;
        }

        /**
         * 单批从 {@code ReconcileCandidateProvider} 拉取的候选数，默认 200
         * @return {@code this}.
         */
        public ReconcileOptions.ReconcileOptionsBuilder batchSize(final int batchSize) {
            this.batchSize$value = batchSize;
            batchSize$set = true;
            return this;
        }

        /**
         * 单轮最多登记的全量重算任务数，默认 500。
         *
         * <p>达到上限时本轮提前结束且<b>不推进游标</b>，剩余候选留待下一轮继续检查，
         * 保证不会因预算耗尽而跳过候选。</p>
         * @return {@code this}.
         */
        public ReconcileOptions.ReconcileOptionsBuilder maxRegistrationsPerRound(final int maxRegistrationsPerRound) {
            this.maxRegistrationsPerRound$value = maxRegistrationsPerRound;
            maxRegistrationsPerRound$set = true;
            return this;
        }

        public ReconcileOptions build() {
            long initialDelayMillis$value = this.initialDelayMillis$value;
            if (!this.initialDelayMillis$set) initialDelayMillis$value = ReconcileOptions.$default$initialDelayMillis();
            long scanIntervalMillis$value = this.scanIntervalMillis$value;
            if (!this.scanIntervalMillis$set) scanIntervalMillis$value = ReconcileOptions.$default$scanIntervalMillis();
            int batchSize$value = this.batchSize$value;
            if (!this.batchSize$set) batchSize$value = ReconcileOptions.$default$batchSize();
            int maxRegistrationsPerRound$value = this.maxRegistrationsPerRound$value;
            if (!this.maxRegistrationsPerRound$set) maxRegistrationsPerRound$value = ReconcileOptions.$default$maxRegistrationsPerRound();
            return new ReconcileOptions(initialDelayMillis$value, scanIntervalMillis$value, batchSize$value, maxRegistrationsPerRound$value);
        }

        @Override
        public String toString() {
            return "ReconcileOptions.ReconcileOptionsBuilder(initialDelayMillis$value=" + this.initialDelayMillis$value + ", scanIntervalMillis$value=" + this.scanIntervalMillis$value + ", batchSize$value=" + this.batchSize$value + ", maxRegistrationsPerRound$value=" + this.maxRegistrationsPerRound$value + ")";
        }
    }

    public static ReconcileOptions.ReconcileOptionsBuilder builder() {
        return new ReconcileOptions.ReconcileOptionsBuilder();
    }

    /**
     * 首次扫描延迟（毫秒），默认 60000。避免与启动期自重算争抢资源
     */
    public long getInitialDelayMillis() {
        return this.initialDelayMillis;
    }

    /**
     * 扫描周期（毫秒），默认 30000
     */
    public long getScanIntervalMillis() {
        return this.scanIntervalMillis;
    }

    /**
     * 单批从 {@code ReconcileCandidateProvider} 拉取的候选数，默认 200
     */
    public int getBatchSize() {
        return this.batchSize;
    }

    /**
     * 单轮最多登记的全量重算任务数，默认 500。
     *
     * <p>达到上限时本轮提前结束且<b>不推进游标</b>，剩余候选留待下一轮继续检查，
     * 保证不会因预算耗尽而跳过候选。</p>
     */
    public int getMaxRegistrationsPerRound() {
        return this.maxRegistrationsPerRound;
    }

    @Override
    public String toString() {
        return "ReconcileOptions(initialDelayMillis=" + this.getInitialDelayMillis() + ", scanIntervalMillis=" + this.getScanIntervalMillis() + ", batchSize=" + this.getBatchSize() + ", maxRegistrationsPerRound=" + this.getMaxRegistrationsPerRound() + ")";
    }
}
