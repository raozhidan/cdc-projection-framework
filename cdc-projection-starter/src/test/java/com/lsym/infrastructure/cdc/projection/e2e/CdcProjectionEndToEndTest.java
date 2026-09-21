package com.lsym.infrastructure.cdc.projection.e2e;

import com.lsym.infrastructure.cdc.projection.enums.ChangeType;
import com.lsym.infrastructure.cdc.projection.model.CdcRowChangeEvent;
import com.lsym.infrastructure.cdc.projection.model.ProjectionWriteResult;
import com.lsym.infrastructure.cdc.projection.model.SnapshotOutcome;
import com.lsym.infrastructure.cdc.projection.model.SnapshotResult;
import com.lsym.infrastructure.cdc.projection.redis.CdcProjectionLuaScripts;
import com.lsym.infrastructure.cdc.projection.redis.RedisProjectionTaskStore;
import com.lsym.infrastructure.cdc.projection.runtime.CdcProjectionMetrics;
import com.lsym.infrastructure.cdc.projection.runtime.CdcRouteEngine;
import com.lsym.infrastructure.cdc.projection.runtime.ProjectionRegistrar;
import com.lsym.infrastructure.cdc.projection.runtime.ProjectionRouteRegistry;
import com.lsym.infrastructure.cdc.projection.runtime.ProjectionWorker;
import com.lsym.infrastructure.cdc.projection.runtime.ProjectionWorkerOptions;
import com.lsym.infrastructure.cdc.projection.runtime.ScheduledProjectionTrigger;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionDescriptor;
import com.lsym.infrastructure.cdc.projection.spi.QueryWriter;
import com.lsym.infrastructure.cdc.projection.spi.SnapshotLoader;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.ServerSocket;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * CDC 投影主线端到端验证。
 *
 * <p>模拟一条 binlog INSERT 事件走完全流程：
 * CdcRowChangeEvent → CdcRouteEngine 路由 → ProjectionRegistrar 合并登记 →
 * Redis 缓冲层 → ScheduledProjectionTrigger 保底扫描 → ProjectionWorker 领取 →
 * SnapshotLoader 一致读 → QueryWriter CAS 写读表 → taskStore.complete。</p>
 *
 * @author lsym
 */
class CdcProjectionEndToEndTest {

    private static Process redisProcess;
    private static int redisPort;
    private static LettuceConnectionFactory connectionFactory;

    private StringRedisTemplate redisTemplate;
    private RedisProjectionTaskStore store;
    private TestSnapshotLoader snapshotLoader;
    private TestQueryWriter queryWriter;
    private ProjectionWorker worker;
    private ScheduledProjectionTrigger trigger;
    private ProjectionRegistrar registrar;

    @BeforeAll
    static void startRedis() throws Exception {
        Assumptions.assumeTrue(redisServerAvailable(),
                "当前环境缺少 redis-server 可执行文件，跳过端到端集成测试");
        redisPort = freePort();
        redisProcess = new ProcessBuilder(
                "redis-server",
                "--port", String.valueOf(redisPort),
                "--save", "",
                "--appendonly", "no"
        ).redirectErrorStream(true).start();
        waitForRedisReady(redisProcess);

        RedisStandaloneConfiguration configuration = new RedisStandaloneConfiguration("127.0.0.1", redisPort);
        connectionFactory = new LettuceConnectionFactory(configuration);
        connectionFactory.afterPropertiesSet();
    }

    @AfterAll
    static void stopRedis() {
        if (connectionFactory != null) {
            connectionFactory.destroy();
        }
        if (redisProcess != null) {
            redisProcess.destroy();
        }
    }

    @BeforeEach
    void setUp() {
        redisTemplate = new StringRedisTemplate(connectionFactory);
        redisTemplate.afterPropertiesSet();
        redisTemplate.getConnectionFactory().getConnection().serverCommands().flushDb();

        store = new RedisProjectionTaskStore(
                redisTemplate,
                "cdc:projection",
                CdcProjectionLuaScripts.register(),
                CdcProjectionLuaScripts.claim(),
                CdcProjectionLuaScripts.reclaimExpiredLeases(),
                CdcProjectionLuaScripts.renewLease(),
                CdcProjectionLuaScripts.complete(),
                CdcProjectionLuaScripts.markRetry(),
                CdcProjectionLuaScripts.updateStatus());
        snapshotLoader = new TestSnapshotLoader();
        queryWriter = new TestQueryWriter();

        ProjectionDescriptor descriptor = new OrderSummaryDescriptor();
        ProjectionRouteRegistry registry = new ProjectionRouteRegistry(List.of(descriptor));
        CdcRouteEngine routeEngine = new CdcRouteEngine(
                registry, null, null, null, CdcProjectionMetrics.noop());

        ProjectionWorkerOptions options = ProjectionWorkerOptions.builder()
                .scanIntervalMillis(20L)
                .scanLimit(10)
                .leaseSeconds(60)
                .build();

        worker = new ProjectionWorker(
                "order-summary", "test-worker", "0",
                store, snapshotLoader, queryWriter, null, options);
        trigger = new ScheduledProjectionTrigger(store, worker, options);
        registrar = new ProjectionRegistrar(routeEngine, store, trigger, CdcProjectionMetrics.noop());
    }

    @AfterEach
    void tearDown() {
        if (trigger != null) trigger.stop();
        if (worker != null) worker.stop();
        redisTemplate.getConnectionFactory().getConnection().serverCommands().flushDb();
    }

    @Test
    @DisplayName("主线：binlog INSERT → 路由 → 登记 → 领取 → 快照 → 写读表 → 完成")
    void binlogInsertFlowsThroughToQueryWriteAndComplete() {
        trigger.start();
        worker.start();

        CdcRowChangeEvent event = CdcRowChangeEvent.builder()
                .table("oms_order")
                .changeType(ChangeType.INSERT)
                .afterImage(Map.of(
                        "order_no", "O1",
                        "version", 5,
                        "tenant_id", 42))
                .changedColumns(Collections.emptySet())
                .build();

        int registered = registrar.register(event);
        assertEquals(1, registered, "应登记 1 个投影任务");

        awaitTrue(() -> queryWriter.called, 5000);

        assertTrue(queryWriter.called, "QueryWriter 应被调用");
        assertEquals(42L, queryWriter.argTenantId);
        assertEquals("O1", queryWriter.argAggregateId);
        assertEquals("snapshot-O1", queryWriter.argSnapshot);
        assertEquals(5L, queryWriter.argOwnerVersion);
        assertEquals(0, queryWriter.argEpoch);

        awaitTrue(() -> {
            Object status = redisTemplate.opsForHash().get(
                    "cdc:projection:task:order-summary:42:O1", "taskStatus");
            return "DONE".equals(status);
        }, 5000);
    }

    private static void awaitTrue(BooleanSupplier condition, long timeoutMillis) {
        long deadline = System.currentTimeMillis() + timeoutMillis;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("等待被中断", e);
            }
        }
        throw new AssertionError("等待条件在 " + timeoutMillis + "ms 内未成立");
    }

    private static int freePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    /**
     * 探测 redis-server 是否可用（PATH 上存在且可执行）。
     * 缺失时按 Assumption 跳过本类用例，有 redis-server 的 CI/环境仍会完整执行。
     */
    private static boolean redisServerAvailable() {
        Process probe;
        try {
            probe = new ProcessBuilder("redis-server", "--version")
                    .redirectErrorStream(true).start();
        } catch (IOException e) {
            return false;
        }
        try {
            boolean exited = probe.waitFor(15, TimeUnit.SECONDS);
            return exited && probe.exitValue() == 0;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } finally {
            probe.destroyForcibly();
        }
    }

    private static void waitForRedisReady(Process process) throws Exception {
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(process.getInputStream()))) {
            String line;
            long deadline = System.currentTimeMillis() + 5000L;
            while (System.currentTimeMillis() < deadline && (line = reader.readLine()) != null) {
                if (line.contains("Ready to accept")) {
                    return;
                }
            }
        }
    }

    /** 投影描述符桩：order-summary 投影订阅 oms_order 表。 */
    static class OrderSummaryDescriptor implements ProjectionDescriptor {
        @Override public String projectionCode() { return "order-summary"; }
        @Override public Set<String> sourceTables() { return Set.of("oms_order"); }
        @Override public String aggregateKeyColumn() { return "order_no"; }
        @Override public String tenantColumn() { return "tenant_id"; }
        @Override public String queryTable() { return "order_summary_query"; }
        @Override public Set<String> queryUniqueKeys() { return Set.of("order_no"); }
    }

    /** 快照回读桩：返回 READY + 模拟快照。 */
    static class TestSnapshotLoader implements SnapshotLoader<String> {
        @Override
        public SnapshotResult<String> load(Long tenantId, String aggregateId) {
            return SnapshotResult.<String>builder()
                    .outcome(SnapshotOutcome.READY)
                    .snapshot("snapshot-" + aggregateId)
                    .ownerVersion(5L)
                    .build();
        }
    }

    /** 读表写入桩：记录调用参数并返回 applied。 */
    static class TestQueryWriter implements QueryWriter<String> {
        volatile boolean called = false;
        volatile Long argTenantId;
        volatile String argAggregateId;
        volatile String argSnapshot;
        volatile Long argOwnerVersion;
        volatile Long argRevision;
        volatile Integer argEpoch;

        @Override
        public ProjectionWriteResult write(Long tenantId, String aggregateId, String snapshot,
                                            Long candidateOwnerVersion, Long candidateRevision,
                                            Integer candidateWriterEpoch) {
            called = true;
            argTenantId = tenantId;
            argAggregateId = aggregateId;
            argSnapshot = snapshot;
            argOwnerVersion = candidateOwnerVersion;
            argRevision = candidateRevision;
            argEpoch = candidateWriterEpoch;
            return ProjectionWriteResult.applied();
        }
    }
}
