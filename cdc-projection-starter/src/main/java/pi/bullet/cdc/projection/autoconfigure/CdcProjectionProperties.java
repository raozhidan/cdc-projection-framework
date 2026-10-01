package pi.bullet.cdc.projection.autoconfigure;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * CDC 投影框架配置。
 *
 * <p>配置前缀 {@value #PREFIX}。所有配置项都提供开箱默认值，未显式配置时框架按
 * 单租户、不分片、单数据源、MQ 驱动登记、开启观测的组合装配。</p>
 *
 * <p>本配置是启动期配置。任务表前缀、Worker 线程数、租约时长、MQ topic 与消费组
 * 变更后需要滚动重启，不支持运行时动态刷新。</p>
 *
 * @author bullet
 */
@ConfigurationProperties(prefix = CdcProjectionProperties.PREFIX)
public class CdcProjectionProperties {
    /**
     * 配置前缀
     */
    public static final String PREFIX = "cdc-projection";
    /**
     * 是否启用 CDC 投影框架，关闭后不装配任何投影运行时组件
     */
    private boolean enabled = true;
    /**
     * Redis 缓冲层配置
     */
    private Redis redis = new Redis();
    /**
     * Worker 执行配置
     */
    private Worker worker = new Worker();
    /**
     * CDC 消费入口配置
     */
    private Consumer consumer = new Consumer();
    /**
     * 观测配置
     */
    private Observer observer = new Observer();
    /**
     * 租户解析配置
     */
    private Tenant tenant = new Tenant();
    /**
     * 跨实例通知与 MIRROR 快照配置
     */
    private Notify notify = new Notify();
    /**
     * 对账自愈配置
     */
    private Reconcile reconcile = new Reconcile();
    /**
     * 运维管理端点配置
     */
    private Admin admin = new Admin();

    /**
     * 跨实例通知配置。
     *
     * <p>开启后，Registrar 合并登记成功时：</p>
     * <ul>
     *     <li>向 Redis List {@code notify:{projection}} 发一条信号，唤醒其他实例的 Worker 立即扫描；</li>
     *     <li>把 afterImage 写入 Redis Hash，供 MIRROR 模式跨实例复用，miss 时自动降级为源库回读。</li>
     * </ul>
     * <p>通知是不可靠的提速信号，正确性由周期扫描兜底。</p>
     */
    public static class Notify {
        /**
         * 是否启用跨实例通知与 MIRROR 快照存储。默认 false，保持单实例/无 Redis 协调环境的旧行为。
         */
        private boolean enabled = false;
        /**
         * MIRROR 快照在 Redis 中的 TTL（秒），默认 300。
         */
        private long snapshotTtlSeconds = 300L;
        /**
         * Redis 通知监听异常时的重试间隔（毫秒），默认 1000。
         */
        private long listenerRetryBackoffMillis = 1000L;

        public Notify() {
        }

        /**
         * 是否启用跨实例通知与 MIRROR 快照存储。默认 false，保持单实例/无 Redis 协调环境的旧行为。
         */
        public boolean isEnabled() {
            return this.enabled;
        }

        /**
         * MIRROR 快照在 Redis 中的 TTL（秒），默认 300。
         */
        public long getSnapshotTtlSeconds() {
            return this.snapshotTtlSeconds;
        }

        /**
         * Redis 通知监听异常时的重试间隔（毫秒），默认 1000。
         */
        public long getListenerRetryBackoffMillis() {
            return this.listenerRetryBackoffMillis;
        }

        /**
         * 是否启用跨实例通知与 MIRROR 快照存储。默认 false，保持单实例/无 Redis 协调环境的旧行为。
         */
        public void setEnabled(final boolean enabled) {
            this.enabled = enabled;
        }

        /**
         * MIRROR 快照在 Redis 中的 TTL（秒），默认 300。
         */
        public void setSnapshotTtlSeconds(final long snapshotTtlSeconds) {
            this.snapshotTtlSeconds = snapshotTtlSeconds;
        }

        /**
         * Redis 通知监听异常时的重试间隔（毫秒），默认 1000。
         */
        public void setListenerRetryBackoffMillis(final long listenerRetryBackoffMillis) {
            this.listenerRetryBackoffMillis = listenerRetryBackoffMillis;
        }

        @Override
        public boolean equals(final java.lang.Object o) {
            if (o == this) return true;
            if (!(o instanceof CdcProjectionProperties.Notify)) return false;
            final CdcProjectionProperties.Notify other = (CdcProjectionProperties.Notify) o;
            if (!other.canEqual((java.lang.Object) this)) return false;
            if (this.isEnabled() != other.isEnabled()) return false;
            if (this.getSnapshotTtlSeconds() != other.getSnapshotTtlSeconds()) return false;
            if (this.getListenerRetryBackoffMillis() != other.getListenerRetryBackoffMillis()) return false;
            return true;
        }

        protected boolean canEqual(final java.lang.Object other) {
            return other instanceof CdcProjectionProperties.Notify;
        }

        @Override
        public int hashCode() {
            final int PRIME = 59;
            int result = 1;
            result = result * PRIME + (this.isEnabled() ? 79 : 97);
            final long $snapshotTtlSeconds = this.getSnapshotTtlSeconds();
            result = result * PRIME + (int) ($snapshotTtlSeconds >>> 32 ^ $snapshotTtlSeconds);
            final long $listenerRetryBackoffMillis = this.getListenerRetryBackoffMillis();
            result = result * PRIME + (int) ($listenerRetryBackoffMillis >>> 32 ^ $listenerRetryBackoffMillis);
            return result;
        }

        @Override
        public String toString() {
            return "CdcProjectionProperties.Notify(enabled=" + this.isEnabled() + ", snapshotTtlSeconds=" + this.getSnapshotTtlSeconds() + ", listenerRetryBackoffMillis=" + this.getListenerRetryBackoffMillis() + ")";
        }
    }

    /**
     * Redis 缓冲层配置。
     *
     * <p>控制任务缓冲层的 Redis 命名空间、过期策略与领取批量大小。</p>
     */
    public static class Redis {
        /**
         * Redis Key 命名空间，默认 {@code cdc:projection}
         */
        private String namespace = "cdc:projection";
        /**
         * 完成任务保留时长（秒），默认 86400（1天）
         */
        private int doneTtlSeconds = 86400;
        /**
         * 单次领取批量大小，默认 10
         */
        private int claimBatchSize = 10;
        /**
         * 是否在每次领取前自动回收过期租约（CLAIMED 且租约到期翻回 PENDING 重新入队），默认 true
         */
        private boolean claimedGcEnabled = true;

        public Redis() {
        }

        /**
         * Redis Key 命名空间，默认 {@code cdc:projection}
         */
        public String getNamespace() {
            return this.namespace;
        }

        /**
         * 完成任务保留时长（秒），默认 86400（1天）
         */
        public int getDoneTtlSeconds() {
            return this.doneTtlSeconds;
        }

        /**
         * 单次领取批量大小，默认 10
         */
        public int getClaimBatchSize() {
            return this.claimBatchSize;
        }

        /**
         * 是否在每次领取前自动回收过期租约（CLAIMED 且租约到期翻回 PENDING 重新入队），默认 true
         */
        public boolean isClaimedGcEnabled() {
            return this.claimedGcEnabled;
        }

        /**
         * Redis Key 命名空间，默认 {@code cdc:projection}
         */
        public void setNamespace(final String namespace) {
            this.namespace = namespace;
        }

        /**
         * 完成任务保留时长（秒），默认 86400（1天）
         */
        public void setDoneTtlSeconds(final int doneTtlSeconds) {
            this.doneTtlSeconds = doneTtlSeconds;
        }

        /**
         * 单次领取批量大小，默认 10
         */
        public void setClaimBatchSize(final int claimBatchSize) {
            this.claimBatchSize = claimBatchSize;
        }

        /**
         * 是否在每次领取前自动回收过期租约（CLAIMED 且租约到期翻回 PENDING 重新入队），默认 true
         */
        public void setClaimedGcEnabled(final boolean claimedGcEnabled) {
            this.claimedGcEnabled = claimedGcEnabled;
        }

        @Override
        public boolean equals(final java.lang.Object o) {
            if (o == this) return true;
            if (!(o instanceof CdcProjectionProperties.Redis)) return false;
            final CdcProjectionProperties.Redis other = (CdcProjectionProperties.Redis) o;
            if (!other.canEqual((java.lang.Object) this)) return false;
            if (this.getDoneTtlSeconds() != other.getDoneTtlSeconds()) return false;
            if (this.getClaimBatchSize() != other.getClaimBatchSize()) return false;
            if (this.isClaimedGcEnabled() != other.isClaimedGcEnabled()) return false;
            final java.lang.Object this$namespace = this.getNamespace();
            final java.lang.Object other$namespace = other.getNamespace();
            if (this$namespace == null ? other$namespace != null : !this$namespace.equals(other$namespace)) return false;
            return true;
        }

        protected boolean canEqual(final java.lang.Object other) {
            return other instanceof CdcProjectionProperties.Redis;
        }

        @Override
        public int hashCode() {
            final int PRIME = 59;
            int result = 1;
            result = result * PRIME + this.getDoneTtlSeconds();
            result = result * PRIME + this.getClaimBatchSize();
            result = result * PRIME + (this.isClaimedGcEnabled() ? 79 : 97);
            final java.lang.Object $namespace = this.getNamespace();
            result = result * PRIME + ($namespace == null ? 43 : $namespace.hashCode());
            return result;
        }

        @Override
        public String toString() {
            return "CdcProjectionProperties.Redis(namespace=" + this.getNamespace() + ", doneTtlSeconds=" + this.getDoneTtlSeconds() + ", claimBatchSize=" + this.getClaimBatchSize() + ", claimedGcEnabled=" + this.isClaimedGcEnabled() + ")";
        }
    }

    /**
     * Worker 执行配置。
     *
     * <p>控制任务领取租约、轮询节奏、重试退避与并发线程数。</p>
     */
    public static class Worker {
        /**
         * 任务租约时长（秒）。应大于一次投影执行的 P99 耗时，
         * 并小于运维可接受的卡死恢复窗口
         */
        private int leaseSeconds = 60;
        /**
         * 领取到任务后单轮处理之间的轮询间隔（毫秒）
         */
        private long pollIntervalMillis = 200L;
        /**
         * 单个任务最大重试次数，超过后标记 FAILED 等待人工介入
         */
        private int retryMaxAttempts = 3;
        /**
         * 普通失败的重试退避时长（秒）
         */
        private int retryBackoffSeconds = 5;
        /**
         * 上游聚合未就绪（DependencyUnresolved）的退避时长（秒），
         * 通常显著大于普通失败退避，避免高频空转追赶未就绪依赖
         */
        private int dependencyBackoffSeconds = 30;
        /**
         * 无可领取任务时的保底扫描间隔（毫秒）
         */
        private long scanIntervalMillis = 1000L;
        /**
         * 单次保底扫描最大条数，默认 100
         */
        private int scanLimit = 100;
        /**
         * 死信阈值。同一任务技术失败次数（存储侧累计，跨实例共享）
         * 超过该值后标记 DEAD 进入死信集合，默认 10
         */
        private int deadLetterThreshold = 10;
        /**
         * Worker 并发线程数，默认取当前运行环境可用处理器数
         */
        private int threads = Runtime.getRuntime().availableProcessors();
        /**
         * 领取者实例标识（任务表 claim_owner 列，运维可见）。
         * 为空时自动生成 {@code 应用名#主机名}，多实例部署建议显式配置以便区分节点
         */
        private String claimOwner = "";
        /**
         * 本实例 Writer Epoch，写读表时作为防旧写覆盖的候选 Epoch。
         * 默认 0；发版推进读表 Epoch 时，老实例应配置旧值避免越权写入
         */
        private int writerEpoch = 0;
        /**
         * 是否启用 CAS UPDATE 快速路径。启用后合并 SELECT FOR UPDATE + UPDATE 为单条 SQL，
         * 减少一次网络往返。
         *
         * <p><b>前提</b>：JDBC 连接串必须设置 {@code useAffectedRows=true}，
         * 否则 MySQL Connector/J 的 CLIENT_FOUND_ROWS 会导致判定错误。</p>
         *
         * <p>默认 false，使用安全的 SELECT FOR UPDATE + Java 比较路径。</p>
         */
        private boolean casUpdateEnabled = false;

        public Worker() {
        }

        /**
         * 任务租约时长（秒）。应大于一次投影执行的 P99 耗时，
         * 并小于运维可接受的卡死恢复窗口
         */
        public int getLeaseSeconds() {
            return this.leaseSeconds;
        }

        /**
         * 领取到任务后单轮处理之间的轮询间隔（毫秒）
         */
        public long getPollIntervalMillis() {
            return this.pollIntervalMillis;
        }

        /**
         * 单个任务最大重试次数，超过后标记 FAILED 等待人工介入
         */
        public int getRetryMaxAttempts() {
            return this.retryMaxAttempts;
        }

        /**
         * 普通失败的重试退避时长（秒）
         */
        public int getRetryBackoffSeconds() {
            return this.retryBackoffSeconds;
        }

        /**
         * 上游聚合未就绪（DependencyUnresolved）的退避时长（秒），
         * 通常显著大于普通失败退避，避免高频空转追赶未就绪依赖
         */
        public int getDependencyBackoffSeconds() {
            return this.dependencyBackoffSeconds;
        }

        /**
         * 无可领取任务时的保底扫描间隔（毫秒）
         */
        public long getScanIntervalMillis() {
            return this.scanIntervalMillis;
        }

        /**
         * 单次保底扫描最大条数，默认 100
         */
        public int getScanLimit() {
            return this.scanLimit;
        }

        /**
         * 死信阈值。同一任务技术失败次数（存储侧累计，跨实例共享）
         * 超过该值后标记 DEAD 进入死信集合，默认 10
         */
        public int getDeadLetterThreshold() {
            return this.deadLetterThreshold;
        }

        /**
         * Worker 并发线程数，默认取当前运行环境可用处理器数
         */
        public int getThreads() {
            return this.threads;
        }

        /**
         * 领取者实例标识（任务表 claim_owner 列，运维可见）。
         * 为空时自动生成 {@code 应用名#主机名}，多实例部署建议显式配置以便区分节点
         */
        public String getClaimOwner() {
            return this.claimOwner;
        }

        /**
         * 本实例 Writer Epoch，写读表时作为防旧写覆盖的候选 Epoch。
         * 默认 0；发版推进读表 Epoch 时，老实例应配置旧值避免越权写入
         */
        public int getWriterEpoch() {
            return this.writerEpoch;
        }

        /**
         * 是否启用 CAS UPDATE 快速路径。启用后合并 SELECT FOR UPDATE + UPDATE 为单条 SQL，
         * 减少一次网络往返。
         *
         * <p><b>前提</b>：JDBC 连接串必须设置 {@code useAffectedRows=true}，
         * 否则 MySQL Connector/J 的 CLIENT_FOUND_ROWS 会导致判定错误。</p>
         *
         * <p>默认 false，使用安全的 SELECT FOR UPDATE + Java 比较路径。</p>
         */
        public boolean isCasUpdateEnabled() {
            return this.casUpdateEnabled;
        }

        /**
         * 任务租约时长（秒）。应大于一次投影执行的 P99 耗时，
         * 并小于运维可接受的卡死恢复窗口
         */
        public void setLeaseSeconds(final int leaseSeconds) {
            this.leaseSeconds = leaseSeconds;
        }

        /**
         * 领取到任务后单轮处理之间的轮询间隔（毫秒）
         */
        public void setPollIntervalMillis(final long pollIntervalMillis) {
            this.pollIntervalMillis = pollIntervalMillis;
        }

        /**
         * 单个任务最大重试次数，超过后标记 FAILED 等待人工介入
         */
        public void setRetryMaxAttempts(final int retryMaxAttempts) {
            this.retryMaxAttempts = retryMaxAttempts;
        }

        /**
         * 普通失败的重试退避时长（秒）
         */
        public void setRetryBackoffSeconds(final int retryBackoffSeconds) {
            this.retryBackoffSeconds = retryBackoffSeconds;
        }

        /**
         * 上游聚合未就绪（DependencyUnresolved）的退避时长（秒），
         * 通常显著大于普通失败退避，避免高频空转追赶未就绪依赖
         */
        public void setDependencyBackoffSeconds(final int dependencyBackoffSeconds) {
            this.dependencyBackoffSeconds = dependencyBackoffSeconds;
        }

        /**
         * 无可领取任务时的保底扫描间隔（毫秒）
         */
        public void setScanIntervalMillis(final long scanIntervalMillis) {
            this.scanIntervalMillis = scanIntervalMillis;
        }

        /**
         * 单次保底扫描最大条数，默认 100
         */
        public void setScanLimit(final int scanLimit) {
            this.scanLimit = scanLimit;
        }

        /**
         * 死信阈值。同一任务技术失败次数（存储侧累计，跨实例共享）
         * 超过该值后标记 DEAD 进入死信集合，默认 10
         */
        public void setDeadLetterThreshold(final int deadLetterThreshold) {
            this.deadLetterThreshold = deadLetterThreshold;
        }

        /**
         * Worker 并发线程数，默认取当前运行环境可用处理器数
         */
        public void setThreads(final int threads) {
            this.threads = threads;
        }

        /**
         * 领取者实例标识（任务表 claim_owner 列，运维可见）。
         * 为空时自动生成 {@code 应用名#主机名}，多实例部署建议显式配置以便区分节点
         */
        public void setClaimOwner(final String claimOwner) {
            this.claimOwner = claimOwner;
        }

        /**
         * 本实例 Writer Epoch，写读表时作为防旧写覆盖的候选 Epoch。
         * 默认 0；发版推进读表 Epoch 时，老实例应配置旧值避免越权写入
         */
        public void setWriterEpoch(final int writerEpoch) {
            this.writerEpoch = writerEpoch;
        }

        /**
         * 是否启用 CAS UPDATE 快速路径。启用后合并 SELECT FOR UPDATE + UPDATE 为单条 SQL，
         * 减少一次网络往返。
         *
         * <p><b>前提</b>：JDBC 连接串必须设置 {@code useAffectedRows=true}，
         * 否则 MySQL Connector/J 的 CLIENT_FOUND_ROWS 会导致判定错误。</p>
         *
         * <p>默认 false，使用安全的 SELECT FOR UPDATE + Java 比较路径。</p>
         */
        public void setCasUpdateEnabled(final boolean casUpdateEnabled) {
            this.casUpdateEnabled = casUpdateEnabled;
        }

        @Override
        public boolean equals(final java.lang.Object o) {
            if (o == this) return true;
            if (!(o instanceof CdcProjectionProperties.Worker)) return false;
            final CdcProjectionProperties.Worker other = (CdcProjectionProperties.Worker) o;
            if (!other.canEqual((java.lang.Object) this)) return false;
            if (this.getLeaseSeconds() != other.getLeaseSeconds()) return false;
            if (this.getPollIntervalMillis() != other.getPollIntervalMillis()) return false;
            if (this.getRetryMaxAttempts() != other.getRetryMaxAttempts()) return false;
            if (this.getRetryBackoffSeconds() != other.getRetryBackoffSeconds()) return false;
            if (this.getDependencyBackoffSeconds() != other.getDependencyBackoffSeconds()) return false;
            if (this.getScanIntervalMillis() != other.getScanIntervalMillis()) return false;
            if (this.getScanLimit() != other.getScanLimit()) return false;
            if (this.getDeadLetterThreshold() != other.getDeadLetterThreshold()) return false;
            if (this.getThreads() != other.getThreads()) return false;
            if (this.getWriterEpoch() != other.getWriterEpoch()) return false;
            if (this.isCasUpdateEnabled() != other.isCasUpdateEnabled()) return false;
            final java.lang.Object this$claimOwner = this.getClaimOwner();
            final java.lang.Object other$claimOwner = other.getClaimOwner();
            if (this$claimOwner == null ? other$claimOwner != null : !this$claimOwner.equals(other$claimOwner)) return false;
            return true;
        }

        protected boolean canEqual(final java.lang.Object other) {
            return other instanceof CdcProjectionProperties.Worker;
        }

        @Override
        public int hashCode() {
            final int PRIME = 59;
            int result = 1;
            result = result * PRIME + this.getLeaseSeconds();
            final long $pollIntervalMillis = this.getPollIntervalMillis();
            result = result * PRIME + (int) ($pollIntervalMillis >>> 32 ^ $pollIntervalMillis);
            result = result * PRIME + this.getRetryMaxAttempts();
            result = result * PRIME + this.getRetryBackoffSeconds();
            result = result * PRIME + this.getDependencyBackoffSeconds();
            final long $scanIntervalMillis = this.getScanIntervalMillis();
            result = result * PRIME + (int) ($scanIntervalMillis >>> 32 ^ $scanIntervalMillis);
            result = result * PRIME + this.getScanLimit();
            result = result * PRIME + this.getDeadLetterThreshold();
            result = result * PRIME + this.getThreads();
            result = result * PRIME + this.getWriterEpoch();
            result = result * PRIME + (this.isCasUpdateEnabled() ? 79 : 97);
            final java.lang.Object $claimOwner = this.getClaimOwner();
            result = result * PRIME + ($claimOwner == null ? 43 : $claimOwner.hashCode());
            return result;
        }

        @Override
        public String toString() {
            return "CdcProjectionProperties.Worker(leaseSeconds=" + this.getLeaseSeconds() + ", pollIntervalMillis=" + this.getPollIntervalMillis() + ", retryMaxAttempts=" + this.getRetryMaxAttempts() + ", retryBackoffSeconds=" + this.getRetryBackoffSeconds() + ", dependencyBackoffSeconds=" + this.getDependencyBackoffSeconds() + ", scanIntervalMillis=" + this.getScanIntervalMillis() + ", scanLimit=" + this.getScanLimit() + ", deadLetterThreshold=" + this.getDeadLetterThreshold() + ", threads=" + this.getThreads() + ", claimOwner=" + this.getClaimOwner() + ", writerEpoch=" + this.getWriterEpoch() + ", casUpdateEnabled=" + this.isCasUpdateEnabled() + ")";
        }
    }

    /**
     * CDC 消费入口配置。
     *
     * <p>{@link #mqEnabled} 控制是否注册行变更消息消费者。topic、消费组与 tag 均通过本配置声明，
     * 由框架内置的 RocketMQ 适配层订阅；若消费方使用其他 MQ 客户端，可将
     * {@link #mqEnabled} 置为 false，自行把消息转换为 {@code CdcMessage} 后交给
     * 容器中的 {@code CdcMessageListener} Bean。</p>
     */
    public static class Consumer {
        /**
         * 是否启用 MQ 消费入口。关闭后框架不注册行变更消息消费者 Bean，
         * 仅保留由业务或 Reconcile 主动登记任务的路径
         */
        private boolean mqEnabled = true;
        /**
         * 行变更消息 topic，默认 {@code cdc-row-change}
         */
        private String topic = "cdc-row-change";
        /**
         * 行变更消息消费组。多实例部署共享同一消费组以实现负载均摊
         */
        private String consumerGroup = "cdc-projection-group";
        /**
         * 消息过滤标签，默认 {@code *} 订阅全部
         */
        private String[] tags = {"*"};
        /**
         * RocketMQ 5.x gRPC 接入点（Endpoint），形如 {@code 127.0.0.1:8080}。
         * 为空时不装配内置 RocketMQ 消费者，仅注册 {@code CdcMessageListener} Bean，
         * 由消费方自行绑定 MQ。
         */
        private String endpoints = "";
        /**
         * RocketMQ 访问密钥。未开启 ACL 时留空，留空则不启用静态凭证
         */
        private String accessKey = "";
        /**
         * RocketMQ 访问密钥 Secret。未开启 ACL 时留空
         */
        private String secretKey = "";
        /**
         * 消费者并发线程数，默认 20
         */
        private int consumptionThreadCount = 20;
        /**
         * 消费者单次最大缓存消息数，默认 1024
         */
        private int maxCacheMessageCount = 1024;

        public Consumer() {
        }

        /**
         * 是否启用 MQ 消费入口。关闭后框架不注册行变更消息消费者 Bean，
         * 仅保留由业务或 Reconcile 主动登记任务的路径
         */
        public boolean isMqEnabled() {
            return this.mqEnabled;
        }

        /**
         * 行变更消息 topic，默认 {@code cdc-row-change}
         */
        public String getTopic() {
            return this.topic;
        }

        /**
         * 行变更消息消费组。多实例部署共享同一消费组以实现负载均摊
         */
        public String getConsumerGroup() {
            return this.consumerGroup;
        }

        /**
         * 消息过滤标签，默认 {@code *} 订阅全部
         */
        public String[] getTags() {
            return this.tags;
        }

        /**
         * RocketMQ 5.x gRPC 接入点（Endpoint），形如 {@code 127.0.0.1:8080}。
         * 为空时不装配内置 RocketMQ 消费者，仅注册 {@code CdcMessageListener} Bean，
         * 由消费方自行绑定 MQ。
         */
        public String getEndpoints() {
            return this.endpoints;
        }

        /**
         * RocketMQ 访问密钥。未开启 ACL 时留空，留空则不启用静态凭证
         */
        public String getAccessKey() {
            return this.accessKey;
        }

        /**
         * RocketMQ 访问密钥 Secret。未开启 ACL 时留空
         */
        public String getSecretKey() {
            return this.secretKey;
        }

        /**
         * 消费者并发线程数，默认 20
         */
        public int getConsumptionThreadCount() {
            return this.consumptionThreadCount;
        }

        /**
         * 消费者单次最大缓存消息数，默认 1024
         */
        public int getMaxCacheMessageCount() {
            return this.maxCacheMessageCount;
        }

        /**
         * 是否启用 MQ 消费入口。关闭后框架不注册行变更消息消费者 Bean，
         * 仅保留由业务或 Reconcile 主动登记任务的路径
         */
        public void setMqEnabled(final boolean mqEnabled) {
            this.mqEnabled = mqEnabled;
        }

        /**
         * 行变更消息 topic，默认 {@code cdc-row-change}
         */
        public void setTopic(final String topic) {
            this.topic = topic;
        }

        /**
         * 行变更消息消费组。多实例部署共享同一消费组以实现负载均摊
         */
        public void setConsumerGroup(final String consumerGroup) {
            this.consumerGroup = consumerGroup;
        }

        /**
         * 消息过滤标签，默认 {@code *} 订阅全部
         */
        public void setTags(final String[] tags) {
            this.tags = tags;
        }

        /**
         * RocketMQ 5.x gRPC 接入点（Endpoint），形如 {@code 127.0.0.1:8080}。
         * 为空时不装配内置 RocketMQ 消费者，仅注册 {@code CdcMessageListener} Bean，
         * 由消费方自行绑定 MQ。
         */
        public void setEndpoints(final String endpoints) {
            this.endpoints = endpoints;
        }

        /**
         * RocketMQ 访问密钥。未开启 ACL 时留空，留空则不启用静态凭证
         */
        public void setAccessKey(final String accessKey) {
            this.accessKey = accessKey;
        }

        /**
         * RocketMQ 访问密钥 Secret。未开启 ACL 时留空
         */
        public void setSecretKey(final String secretKey) {
            this.secretKey = secretKey;
        }

        /**
         * 消费者并发线程数，默认 20
         */
        public void setConsumptionThreadCount(final int consumptionThreadCount) {
            this.consumptionThreadCount = consumptionThreadCount;
        }

        /**
         * 消费者单次最大缓存消息数，默认 1024
         */
        public void setMaxCacheMessageCount(final int maxCacheMessageCount) {
            this.maxCacheMessageCount = maxCacheMessageCount;
        }

        @Override
        public boolean equals(final java.lang.Object o) {
            if (o == this) return true;
            if (!(o instanceof CdcProjectionProperties.Consumer)) return false;
            final CdcProjectionProperties.Consumer other = (CdcProjectionProperties.Consumer) o;
            if (!other.canEqual((java.lang.Object) this)) return false;
            if (this.isMqEnabled() != other.isMqEnabled()) return false;
            if (this.getConsumptionThreadCount() != other.getConsumptionThreadCount()) return false;
            if (this.getMaxCacheMessageCount() != other.getMaxCacheMessageCount()) return false;
            final java.lang.Object this$topic = this.getTopic();
            final java.lang.Object other$topic = other.getTopic();
            if (this$topic == null ? other$topic != null : !this$topic.equals(other$topic)) return false;
            final java.lang.Object this$consumerGroup = this.getConsumerGroup();
            final java.lang.Object other$consumerGroup = other.getConsumerGroup();
            if (this$consumerGroup == null ? other$consumerGroup != null : !this$consumerGroup.equals(other$consumerGroup)) return false;
            if (!java.util.Arrays.deepEquals(this.getTags(), other.getTags())) return false;
            final java.lang.Object this$endpoints = this.getEndpoints();
            final java.lang.Object other$endpoints = other.getEndpoints();
            if (this$endpoints == null ? other$endpoints != null : !this$endpoints.equals(other$endpoints)) return false;
            final java.lang.Object this$accessKey = this.getAccessKey();
            final java.lang.Object other$accessKey = other.getAccessKey();
            if (this$accessKey == null ? other$accessKey != null : !this$accessKey.equals(other$accessKey)) return false;
            final java.lang.Object this$secretKey = this.getSecretKey();
            final java.lang.Object other$secretKey = other.getSecretKey();
            if (this$secretKey == null ? other$secretKey != null : !this$secretKey.equals(other$secretKey)) return false;
            return true;
        }

        protected boolean canEqual(final java.lang.Object other) {
            return other instanceof CdcProjectionProperties.Consumer;
        }

        @Override
        public int hashCode() {
            final int PRIME = 59;
            int result = 1;
            result = result * PRIME + (this.isMqEnabled() ? 79 : 97);
            result = result * PRIME + this.getConsumptionThreadCount();
            result = result * PRIME + this.getMaxCacheMessageCount();
            final java.lang.Object $topic = this.getTopic();
            result = result * PRIME + ($topic == null ? 43 : $topic.hashCode());
            final java.lang.Object $consumerGroup = this.getConsumerGroup();
            result = result * PRIME + ($consumerGroup == null ? 43 : $consumerGroup.hashCode());
            result = result * PRIME + java.util.Arrays.deepHashCode(this.getTags());
            final java.lang.Object $endpoints = this.getEndpoints();
            result = result * PRIME + ($endpoints == null ? 43 : $endpoints.hashCode());
            final java.lang.Object $accessKey = this.getAccessKey();
            result = result * PRIME + ($accessKey == null ? 43 : $accessKey.hashCode());
            final java.lang.Object $secretKey = this.getSecretKey();
            result = result * PRIME + ($secretKey == null ? 43 : $secretKey.hashCode());
            return result;
        }

        @Override
        public String toString() {
            return "CdcProjectionProperties.Consumer(mqEnabled=" + this.isMqEnabled() + ", topic=" + this.getTopic() + ", consumerGroup=" + this.getConsumerGroup() + ", tags=" + java.util.Arrays.deepToString(this.getTags()) + ", endpoints=" + this.getEndpoints() + ", accessKey=" + this.getAccessKey() + ", secretKey=" + this.getSecretKey() + ", consumptionThreadCount=" + this.getConsumptionThreadCount() + ", maxCacheMessageCount=" + this.getMaxCacheMessageCount() + ")";
        }
    }

    /**
     * 观测配置。
     *
     * <p>指标门面默认 noop，由消费方覆盖 Bean 接入指标后端；
     * 健康检查关闭后不注册投影健康探测组件。</p>
     */
    public static class Observer {
        /**
         * 是否启用健康检查。关闭后不注册投影健康探测组件
         */
        private boolean healthEnabled = true;

        public Observer() {
        }

        /**
         * 是否启用健康检查。关闭后不注册投影健康探测组件
         */
        public boolean isHealthEnabled() {
            return this.healthEnabled;
        }

        /**
         * 是否启用健康检查。关闭后不注册投影健康探测组件
         */
        public void setHealthEnabled(final boolean healthEnabled) {
            this.healthEnabled = healthEnabled;
        }

        @Override
        public boolean equals(final java.lang.Object o) {
            if (o == this) return true;
            if (!(o instanceof CdcProjectionProperties.Observer)) return false;
            final CdcProjectionProperties.Observer other = (CdcProjectionProperties.Observer) o;
            if (!other.canEqual((java.lang.Object) this)) return false;
            if (this.isHealthEnabled() != other.isHealthEnabled()) return false;
            return true;
        }

        protected boolean canEqual(final java.lang.Object other) {
            return other instanceof CdcProjectionProperties.Observer;
        }

        @Override
        public int hashCode() {
            final int PRIME = 59;
            int result = 1;
            result = result * PRIME + (this.isHealthEnabled() ? 79 : 97);
            return result;
        }

        @Override
        public String toString() {
            return "CdcProjectionProperties.Observer(healthEnabled=" + this.isHealthEnabled() + ")";
        }
    }

    /**
     * 租户解析配置。
     *
     * <p>并非所有源表都带租户关联字段（共享表、配置表、参照表等）。
     * 通过 {@link #exemptTables} 显式声明这些无租户列的表，命中后
     * {@code RowColumnTenantResolver} 不再读取租户列，直接落到 {@link #defaultTenantId}，
     * 以便被正常投影，而不会被误判为租户字段缺失的数据错误而被丢弃。</p>
     *
     * <p>豁免清单外的表仍按严格语义解析：租户列缺失/空白/非法会被
     * {@code CdcRouteEngine} 按“丢弃该投影登记并告警”处理。也即是说，
     * <b>只有显式声明为无租户的表才会落到默认租户</b>，避免租户数据被错误写入默认租户。</p>
     */
    public static class Tenant {
        /**
         * 无租户列豁免表清单，命中后直接落到 {@link #defaultTenantId}。
         *
         * <p>支持裸表名（如 {@code oms_config}）或 {@code schema.table} 全名
         * （如 {@code oms_business.oms_config}），匹配时忽略大小写。默认空集合，
         * 表示所有表都按严格租户语义解析。</p>
         */
        private java.util.List<String> exemptTables = new java.util.ArrayList<>();
        /**
         * 无租户列表的默认租户标识，默认 {@code 0L}，与仓库内
         * “非租户场景 tenantId=0” 约定一致。
         */
        private long defaultTenantId = 0L;

        public Tenant() {
        }

        /**
         * 无租户列豁免表清单，命中后直接落到 {@link #defaultTenantId}。
         *
         * <p>支持裸表名（如 {@code oms_config}）或 {@code schema.table} 全名
         * （如 {@code oms_business.oms_config}），匹配时忽略大小写。默认空集合，
         * 表示所有表都按严格租户语义解析。</p>
         */
        public java.util.List<String> getExemptTables() {
            return this.exemptTables;
        }

        /**
         * 无租户列表的默认租户标识，默认 {@code 0L}，与仓库内
         * “非租户场景 tenantId=0” 约定一致。
         */
        public long getDefaultTenantId() {
            return this.defaultTenantId;
        }

        /**
         * 无租户列豁免表清单，命中后直接落到 {@link #defaultTenantId}。
         *
         * <p>支持裸表名（如 {@code oms_config}）或 {@code schema.table} 全名
         * （如 {@code oms_business.oms_config}），匹配时忽略大小写。默认空集合，
         * 表示所有表都按严格租户语义解析。</p>
         */
        public void setExemptTables(final java.util.List<String> exemptTables) {
            this.exemptTables = exemptTables;
        }

        /**
         * 无租户列表的默认租户标识，默认 {@code 0L}，与仓库内
         * “非租户场景 tenantId=0” 约定一致。
         */
        public void setDefaultTenantId(final long defaultTenantId) {
            this.defaultTenantId = defaultTenantId;
        }

        @Override
        public boolean equals(final java.lang.Object o) {
            if (o == this) return true;
            if (!(o instanceof CdcProjectionProperties.Tenant)) return false;
            final CdcProjectionProperties.Tenant other = (CdcProjectionProperties.Tenant) o;
            if (!other.canEqual((java.lang.Object) this)) return false;
            if (this.getDefaultTenantId() != other.getDefaultTenantId()) return false;
            final java.lang.Object this$exemptTables = this.getExemptTables();
            final java.lang.Object other$exemptTables = other.getExemptTables();
            if (this$exemptTables == null ? other$exemptTables != null : !this$exemptTables.equals(other$exemptTables)) return false;
            return true;
        }

        protected boolean canEqual(final java.lang.Object other) {
            return other instanceof CdcProjectionProperties.Tenant;
        }

        @Override
        public int hashCode() {
            final int PRIME = 59;
            int result = 1;
            final long $defaultTenantId = this.getDefaultTenantId();
            result = result * PRIME + (int) ($defaultTenantId >>> 32 ^ $defaultTenantId);
            final java.lang.Object $exemptTables = this.getExemptTables();
            result = result * PRIME + ($exemptTables == null ? 43 : $exemptTables.hashCode());
            return result;
        }

        @Override
        public String toString() {
            return "CdcProjectionProperties.Tenant(exemptTables=" + this.getExemptTables() + ", defaultTenantId=" + this.getDefaultTenantId() + ")";
        }
    }

    /**
     * 对账自愈配置。
     *
     * <p>对账是「事件丢失/多事件退化/补列未命中」等场景的兜底路径：周期遍历候选聚合，
     * 由消费方实现的 {@code ReconcileChecker} 比对 Owner 与 Query，发现差异后登记
     * 全量重算任务走正常 Worker 路径。默认节奏刻意放慢，避免对账风暴打满 Worker。</p>
     *
     * <p>注意：{@link #enabled} 为 true 只是允许装配，真正启动扫描还要求容器中存在
     * {@code ReconcileCandidateProvider} 与 {@code ReconcileChecker} Bean，
     * 两者缺失时静默不装配（对账是可选能力）。</p>
     */
    public static class Reconcile {
        /**
         * 是否启用对账扫描装配，默认 true
         */
        private boolean enabled = true;
        /**
         * 首次扫描延迟（毫秒），默认 60000，避免与启动期自重算争抢资源
         */
        private long initialDelayMillis = 60000L;
        /**
         * 扫描周期（毫秒），默认 30000
         */
        private long scanIntervalMillis = 30000L;
        /**
         * 单批拉取候选数，默认 200
         */
        private int batchSize = 200;
        /**
         * 单轮最多登记的全量重算任务数，默认 500
         */
        private int maxRegistrationsPerRound = 500;

        public Reconcile() {
        }

        /**
         * 是否启用对账扫描装配，默认 true
         */
        public boolean isEnabled() {
            return this.enabled;
        }

        /**
         * 首次扫描延迟（毫秒），默认 60000，避免与启动期自重算争抢资源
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
         * 单批拉取候选数，默认 200
         */
        public int getBatchSize() {
            return this.batchSize;
        }

        /**
         * 单轮最多登记的全量重算任务数，默认 500
         */
        public int getMaxRegistrationsPerRound() {
            return this.maxRegistrationsPerRound;
        }

        /**
         * 是否启用对账扫描装配，默认 true
         */
        public void setEnabled(final boolean enabled) {
            this.enabled = enabled;
        }

        /**
         * 首次扫描延迟（毫秒），默认 60000，避免与启动期自重算争抢资源
         */
        public void setInitialDelayMillis(final long initialDelayMillis) {
            this.initialDelayMillis = initialDelayMillis;
        }

        /**
         * 扫描周期（毫秒），默认 30000
         */
        public void setScanIntervalMillis(final long scanIntervalMillis) {
            this.scanIntervalMillis = scanIntervalMillis;
        }

        /**
         * 单批拉取候选数，默认 200
         */
        public void setBatchSize(final int batchSize) {
            this.batchSize = batchSize;
        }

        /**
         * 单轮最多登记的全量重算任务数，默认 500
         */
        public void setMaxRegistrationsPerRound(final int maxRegistrationsPerRound) {
            this.maxRegistrationsPerRound = maxRegistrationsPerRound;
        }

        @Override
        public boolean equals(final java.lang.Object o) {
            if (o == this) return true;
            if (!(o instanceof CdcProjectionProperties.Reconcile)) return false;
            final CdcProjectionProperties.Reconcile other = (CdcProjectionProperties.Reconcile) o;
            if (!other.canEqual((java.lang.Object) this)) return false;
            if (this.isEnabled() != other.isEnabled()) return false;
            if (this.getInitialDelayMillis() != other.getInitialDelayMillis()) return false;
            if (this.getScanIntervalMillis() != other.getScanIntervalMillis()) return false;
            if (this.getBatchSize() != other.getBatchSize()) return false;
            if (this.getMaxRegistrationsPerRound() != other.getMaxRegistrationsPerRound()) return false;
            return true;
        }

        protected boolean canEqual(final java.lang.Object other) {
            return other instanceof CdcProjectionProperties.Reconcile;
        }

        @Override
        public int hashCode() {
            final int PRIME = 59;
            int result = 1;
            result = result * PRIME + (this.isEnabled() ? 79 : 97);
            final long $initialDelayMillis = this.getInitialDelayMillis();
            result = result * PRIME + (int) ($initialDelayMillis >>> 32 ^ $initialDelayMillis);
            final long $scanIntervalMillis = this.getScanIntervalMillis();
            result = result * PRIME + (int) ($scanIntervalMillis >>> 32 ^ $scanIntervalMillis);
            result = result * PRIME + this.getBatchSize();
            result = result * PRIME + this.getMaxRegistrationsPerRound();
            return result;
        }

        @Override
        public String toString() {
            return "CdcProjectionProperties.Reconcile(enabled=" + this.isEnabled() + ", initialDelayMillis=" + this.getInitialDelayMillis() + ", scanIntervalMillis=" + this.getScanIntervalMillis() + ", batchSize=" + this.getBatchSize() + ", maxRegistrationsPerRound=" + this.getMaxRegistrationsPerRound() + ")";
        }
    }

    /**
     * 运维管理端点配置。
     *
     * <p>管理端点提供失败/死信任务列表与重放能力。重放会重新登记任务并触发 Worker 执行，
     * 属于<b>写操作</b>，因此默认关闭，需显式开启并配合网关/安全层限制访问来源。</p>
     */
    public static class Admin {
        /**
         * 是否启用运维管理端点，默认 false
         */
        private boolean enabled = false;
        /**
         * 单次列表 / 重放的最大条数，默认 100（实现侧会收敛到上限 500）
         */
        private int maxLimit = 100;

        public Admin() {
        }

        /**
         * 是否启用运维管理端点，默认 false
         */
        public boolean isEnabled() {
            return this.enabled;
        }

        /**
         * 单次列表 / 重放的最大条数，默认 100（实现侧会收敛到上限 500）
         */
        public int getMaxLimit() {
            return this.maxLimit;
        }

        /**
         * 是否启用运维管理端点，默认 false
         */
        public void setEnabled(final boolean enabled) {
            this.enabled = enabled;
        }

        /**
         * 单次列表 / 重放的最大条数，默认 100（实现侧会收敛到上限 500）
         */
        public void setMaxLimit(final int maxLimit) {
            this.maxLimit = maxLimit;
        }

        @Override
        public boolean equals(final java.lang.Object o) {
            if (o == this) return true;
            if (!(o instanceof CdcProjectionProperties.Admin)) return false;
            final CdcProjectionProperties.Admin other = (CdcProjectionProperties.Admin) o;
            if (!other.canEqual((java.lang.Object) this)) return false;
            if (this.isEnabled() != other.isEnabled()) return false;
            if (this.getMaxLimit() != other.getMaxLimit()) return false;
            return true;
        }

        protected boolean canEqual(final java.lang.Object other) {
            return other instanceof CdcProjectionProperties.Admin;
        }

        @Override
        public int hashCode() {
            final int PRIME = 59;
            int result = 1;
            result = result * PRIME + (this.isEnabled() ? 79 : 97);
            result = result * PRIME + this.getMaxLimit();
            return result;
        }

        @Override
        public String toString() {
            return "CdcProjectionProperties.Admin(enabled=" + this.isEnabled() + ", maxLimit=" + this.getMaxLimit() + ")";
        }
    }

    public CdcProjectionProperties() {
    }

    /**
     * 是否启用 CDC 投影框架，关闭后不装配任何投影运行时组件
     */
    public boolean isEnabled() {
        return this.enabled;
    }

    /**
     * Redis 缓冲层配置
     */
    public Redis getRedis() {
        return this.redis;
    }

    /**
     * Worker 执行配置
     */
    public Worker getWorker() {
        return this.worker;
    }

    /**
     * CDC 消费入口配置
     */
    public Consumer getConsumer() {
        return this.consumer;
    }

    /**
     * 观测配置
     */
    public Observer getObserver() {
        return this.observer;
    }

    /**
     * 租户解析配置
     */
    public Tenant getTenant() {
        return this.tenant;
    }

    /**
     * 跨实例通知与 MIRROR 快照配置
     */
    public Notify getNotify() {
        return this.notify;
    }

    /**
     * 对账自愈配置
     */
    public Reconcile getReconcile() {
        return this.reconcile;
    }

    /**
     * 运维管理端点配置
     */
    public Admin getAdmin() {
        return this.admin;
    }

    /**
     * 是否启用 CDC 投影框架，关闭后不装配任何投影运行时组件
     */
    public void setEnabled(final boolean enabled) {
        this.enabled = enabled;
    }

    /**
     * Redis 缓冲层配置
     */
    public void setRedis(final Redis redis) {
        this.redis = redis;
    }

    /**
     * Worker 执行配置
     */
    public void setWorker(final Worker worker) {
        this.worker = worker;
    }

    /**
     * CDC 消费入口配置
     */
    public void setConsumer(final Consumer consumer) {
        this.consumer = consumer;
    }

    /**
     * 观测配置
     */
    public void setObserver(final Observer observer) {
        this.observer = observer;
    }

    /**
     * 租户解析配置
     */
    public void setTenant(final Tenant tenant) {
        this.tenant = tenant;
    }

    /**
     * 跨实例通知与 MIRROR 快照配置
     */
    public void setNotify(final Notify notify) {
        this.notify = notify;
    }

    /**
     * 对账自愈配置
     */
    public void setReconcile(final Reconcile reconcile) {
        this.reconcile = reconcile;
    }

    /**
     * 运维管理端点配置
     */
    public void setAdmin(final Admin admin) {
        this.admin = admin;
    }

    @Override
    public boolean equals(final java.lang.Object o) {
        if (o == this) return true;
        if (!(o instanceof CdcProjectionProperties)) return false;
        final CdcProjectionProperties other = (CdcProjectionProperties) o;
        if (!other.canEqual((java.lang.Object) this)) return false;
        if (this.isEnabled() != other.isEnabled()) return false;
        final java.lang.Object this$redis = this.getRedis();
        final java.lang.Object other$redis = other.getRedis();
        if (this$redis == null ? other$redis != null : !this$redis.equals(other$redis)) return false;
        final java.lang.Object this$worker = this.getWorker();
        final java.lang.Object other$worker = other.getWorker();
        if (this$worker == null ? other$worker != null : !this$worker.equals(other$worker)) return false;
        final java.lang.Object this$consumer = this.getConsumer();
        final java.lang.Object other$consumer = other.getConsumer();
        if (this$consumer == null ? other$consumer != null : !this$consumer.equals(other$consumer)) return false;
        final java.lang.Object this$observer = this.getObserver();
        final java.lang.Object other$observer = other.getObserver();
        if (this$observer == null ? other$observer != null : !this$observer.equals(other$observer)) return false;
        final java.lang.Object this$tenant = this.getTenant();
        final java.lang.Object other$tenant = other.getTenant();
        if (this$tenant == null ? other$tenant != null : !this$tenant.equals(other$tenant)) return false;
        final java.lang.Object this$notify = this.getNotify();
        final java.lang.Object other$notify = other.getNotify();
        if (this$notify == null ? other$notify != null : !this$notify.equals(other$notify)) return false;
        final java.lang.Object this$reconcile = this.getReconcile();
        final java.lang.Object other$reconcile = other.getReconcile();
        if (this$reconcile == null ? other$reconcile != null : !this$reconcile.equals(other$reconcile)) return false;
        final java.lang.Object this$admin = this.getAdmin();
        final java.lang.Object other$admin = other.getAdmin();
        if (this$admin == null ? other$admin != null : !this$admin.equals(other$admin)) return false;
        return true;
    }

    protected boolean canEqual(final java.lang.Object other) {
        return other instanceof CdcProjectionProperties;
    }

    @Override
    public int hashCode() {
        final int PRIME = 59;
        int result = 1;
        result = result * PRIME + (this.isEnabled() ? 79 : 97);
        final java.lang.Object $redis = this.getRedis();
        result = result * PRIME + ($redis == null ? 43 : $redis.hashCode());
        final java.lang.Object $worker = this.getWorker();
        result = result * PRIME + ($worker == null ? 43 : $worker.hashCode());
        final java.lang.Object $consumer = this.getConsumer();
        result = result * PRIME + ($consumer == null ? 43 : $consumer.hashCode());
        final java.lang.Object $observer = this.getObserver();
        result = result * PRIME + ($observer == null ? 43 : $observer.hashCode());
        final java.lang.Object $tenant = this.getTenant();
        result = result * PRIME + ($tenant == null ? 43 : $tenant.hashCode());
        final java.lang.Object $notify = this.getNotify();
        result = result * PRIME + ($notify == null ? 43 : $notify.hashCode());
        final java.lang.Object $reconcile = this.getReconcile();
        result = result * PRIME + ($reconcile == null ? 43 : $reconcile.hashCode());
        final java.lang.Object $admin = this.getAdmin();
        result = result * PRIME + ($admin == null ? 43 : $admin.hashCode());
        return result;
    }

    @Override
    public String toString() {
        return "CdcProjectionProperties(enabled=" + this.isEnabled() + ", redis=" + this.getRedis() + ", worker=" + this.getWorker() + ", consumer=" + this.getConsumer() + ", observer=" + this.getObserver() + ", tenant=" + this.getTenant() + ", notify=" + this.getNotify() + ", reconcile=" + this.getReconcile() + ", admin=" + this.getAdmin() + ")";
    }
}
