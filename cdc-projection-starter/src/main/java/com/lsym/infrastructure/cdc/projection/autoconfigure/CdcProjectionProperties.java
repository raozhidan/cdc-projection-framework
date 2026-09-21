package com.lsym.infrastructure.cdc.projection.autoconfigure;

import lombok.Data;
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
 * @author lsym
 */
@Data
@ConfigurationProperties(prefix = CdcProjectionProperties.PREFIX)
public class CdcProjectionProperties {

    /**
     * 配置前缀
     */
    public static final String PREFIX = "lsym.cdc.projection";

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
    @Data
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
    }

    /**
     * Redis 缓冲层配置。
     *
     * <p>控制任务缓冲层的 Redis 命名空间、过期策略与领取批量大小。</p>
     */
    @Data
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
    }

    /**
     * Worker 执行配置。
     *
     * <p>控制任务领取租约、轮询节奏、重试退避与并发线程数。</p>
     */
    @Data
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
    }

    /**
     * CDC 消费入口配置。
     *
     * <p>{@link #mqEnabled} 控制是否注册行变更消息消费者。topic、消费组与 tag 均通过本配置声明，
     * 由框架内置的 RocketMQ 适配层订阅；若消费方使用其他 MQ 客户端，可将
     * {@link #mqEnabled} 置为 false，自行把消息转换为 {@code CdcMessage} 后交给
     * 容器中的 {@code CdcMessageListener} Bean。</p>
     */
    @Data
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
    }

    /**
     * 观测配置。
     *
     * <p>指标门面默认 noop，由消费方覆盖 Bean 接入指标后端；
     * 健康检查关闭后不注册投影健康探测组件。</p>
     */
    @Data
    public static class Observer {
        /**
         * 是否启用健康检查。关闭后不注册投影健康探测组件
         */
        private boolean healthEnabled = true;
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
    @Data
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
    @Data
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
    }

    /**
     * 运维管理端点配置。
     *
     * <p>管理端点提供失败/死信任务列表与重放能力。重放会重新登记任务并触发 Worker 执行，
     * 属于<b>写操作</b>，因此默认关闭，需显式开启并配合网关/安全层限制访问来源。</p>
     */
    @Data
    public static class Admin {

        /**
         * 是否启用运维管理端点，默认 false
         */
        private boolean enabled = false;

        /**
         * 单次列表 / 重放的最大条数，默认 100（实现侧会收敛到上限 500）
         */
        private int maxLimit = 100;
    }
}
