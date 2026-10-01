package pi.bullet.cdc.projection.redis;

import pi.bullet.cdc.projection.enums.SourceType;
import pi.bullet.cdc.projection.enums.TaskStatus;
import pi.bullet.cdc.projection.model.ProjectionRegister;
import pi.bullet.cdc.projection.model.ProjectionTask;
import pi.bullet.cdc.projection.model.TaskClaim;
import pi.bullet.cdc.projection.spi.RebuildInflightProvider;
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
import java.time.LocalDateTime;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link RedisProjectionTaskStore} 真实 Redis 集成测试。
 *
 * <p>沿用 {@code RedisFixedSlotLeaseServiceTest} 约定：@BeforeAll 拉起 redis-server，
 * 每个用例前后 flushDb。覆盖合并登记、领取、Revision CAS 完成、退避、失败、废弃、
 * 续租与重建排除。</p>
 *
 * @author bullet
 */
class RedisProjectionTaskStoreTest {

    private static Process redisProcess;
    private static int redisPort;
    private static LettuceConnectionFactory connectionFactory;

    private StringRedisTemplate redisTemplate;
    private RedisProjectionTaskStore store;

    @BeforeAll
    static void startRedis() throws Exception {
        Assumptions.assumeTrue(redisServerAvailable(),
                "当前环境缺少 redis-server 可执行文件，跳过真实 Redis 集成测试");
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

    /**
     * 探测 redis-server 是否可用（PATH 上存在且可执行）。
     * Windows 开发机普遍未安装 redis-server，此时按 Assumption 跳过本类用例而非报错；
     * 有 redis-server 的 CI/环境仍会完整执行。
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
    }

    @AfterEach
    void tearDown() {
        redisTemplate.getConnectionFactory().getConnection().serverCommands().flushDb();
    }

    @Test
    @DisplayName("合并登记：取大版本、按位或 Scope、递增 Revision")
    void registerOrUpdateMergesAndIncrementsRevision() {
        ProjectionRegister r1 = ProjectionRegister.builder()
                .tenantId(42L).projectionCode("order-summary").aggregateId("A")
                .requestedVersion(10L).dirtyScope(0b0001).sourceType(SourceType.CDC)
                .build();
        ProjectionTask t1 = store.registerOrUpdate(r1);
        assertEquals(1L, t1.getTaskRevision());
        assertEquals(10L, t1.getRequestedVersion());
        assertEquals(0b0001, t1.getDirtyScope());
        Long firstId = t1.getId();
        assertNotNull(firstId);

        ProjectionRegister r2 = ProjectionRegister.builder()
                .tenantId(42L).projectionCode("order-summary").aggregateId("A")
                .requestedVersion(7L).dirtyScope(0b0010).sourceType(SourceType.CDC)
                .build();
        ProjectionTask t2 = store.registerOrUpdate(r2);
        assertEquals(firstId, t2.getId());
        assertEquals(2L, t2.getTaskRevision());
        assertEquals(10L, t2.getRequestedVersion());
        assertEquals(0b0011, t2.getDirtyScope());
        assertEquals(TaskStatus.PENDING, t2.getTaskStatus());
    }

    @Test
    @DisplayName("领取：PENDING 任务被领取后状态变 CLAIMED 并返回令牌")
    void claimTransitionsToClaimed() {
        store.registerOrUpdate(register(42L, "order-summary", "A", 1L, 0b0001));
        LocalDateTime now = LocalDateTime.now();
        TaskClaim claim = store.claim("order-summary", "worker-1", 60, now, null);
        Optional<ProjectionTask> task = claim.task();
        assertTrue(task.isPresent());
        ProjectionTask t = task.get();
        assertEquals(TaskStatus.CLAIMED, t.getTaskStatus());
        assertEquals("worker-1", t.getClaimOwner());
        assertNotNull(claim.getLeaseToken());
        assertEquals(t.getTaskRevision(), claim.getClaimedRevision());
    }

    @Test
    @DisplayName("定向领取：按队列 member 领取指定 PENDING 任务")
    void claimMemberTransitionsSpecificTaskToClaimed() {
        store.registerOrUpdate(register(42L, "order-summary", "A", 1L, 0b0001));
        store.registerOrUpdate(register(42L, "order-summary", "B", 1L, 0b0001));

        TaskClaim claim = store.claimMember("order-summary", "42:B", "worker-1",
                60, LocalDateTime.now(), null);

        ProjectionTask task = claim.task().orElseThrow();
        assertEquals("B", task.getAggregateId());
        assertEquals(TaskStatus.CLAIMED, task.getTaskStatus());
        assertEquals("worker-1", task.getClaimOwner());
    }

    @Test
    @DisplayName("扫描：queue 残留 DONE 成员时不得返回已完成任务")
    void scanReadySkipsDoneTaskWhenQueueMemberRemains() {
        ProjectionTask task = store.registerOrUpdate(register(42L, "order-summary", "A", 1L, 0b0001));
        String taskKey = "cdc:projection:task:order-summary:42:A";
        String queueKey = "cdc:projection:queue:order-summary";
        String member = RedisProjectionKeys.member(42L, "A");
        redisTemplate.opsForHash().put(taskKey, "taskStatus", "DONE");
        redisTemplate.opsForZSet().add(queueKey, member, 1D);

        assertTrue(store.scanReady("order-summary", 10, LocalDateTime.now()).isEmpty());
        assertNotNull(task);
    }

    @Test
    @DisplayName("回收：CLAIMED 租约过期后翻回 PENDING 可再次领取")
    void reclaimExpiredLeaseFlipsBackToPending() {
        store.registerOrUpdate(register(42L, "order-summary", "A", 1L, 0b0001));
        LocalDateTime now = LocalDateTime.now();
        TaskClaim claim = store.claim("order-summary", "worker-1", 60, now, null);
        assertTrue(claim.task().isPresent());

        // 时间推进到租约过期之后：批量回收应翻回 PENDING，其他 Worker 可再次领取
        LocalDateTime afterExpiry = now.plusSeconds(120);
        int reclaimed = store.reclaimExpiredLeases("order-summary", afterExpiry);
        assertTrue(reclaimed >= 1, "至少回收本任务");

        TaskClaim second = store.claim("order-summary", "worker-2", 60, afterExpiry, null);
        assertTrue(second.task().isPresent(), "回收后的任务应可再次领取");
        assertEquals("worker-2", second.task().get().getClaimOwner());
    }

    @Test
    @DisplayName("回收：claimUntil 为空串的脏数据也应按过期处理而不抛异常")
    void reclaimExpiredLeaseTreatsBlankClaimUntilAsExpired() {
        ProjectionRegister register = register(42L, "order-summary", "A", 1L, 0b0001);
        ProjectionTask task = store.registerOrUpdate(register);

        String taskKey = "cdc:projection:task:order-summary:42:A";
        String claimedKey = "cdc:projection:claimed:order-summary";
        String queueKey = "cdc:projection:queue:order-summary";

        redisTemplate.opsForHash().put(taskKey, "taskStatus", "CLAIMED");
        redisTemplate.opsForHash().put(taskKey, "leaseToken", "token-1");
        redisTemplate.opsForHash().put(taskKey, "claimUntil", "");
        redisTemplate.opsForHash().put(claimedKey, RedisProjectionKeys.member(42L, "A"), "token-1");
        redisTemplate.opsForZSet().add(queueKey, RedisProjectionKeys.member(42L, "A"), 1D);

        int reclaimed = store.reclaimExpiredLeases("order-summary", LocalDateTime.now().plusSeconds(60));

        assertTrue(reclaimed >= 1, "空串 claimUntil 的脏数据应被回收");
        assertEquals("PENDING", redisTemplate.opsForHash().get(taskKey, "taskStatus"));
        assertNotNull(task);
    }

    @Test
    @DisplayName("在途合并登记：CLAIMED 且租约未过期时 registerOrUpdate 不破坏租约")
    void inFlightRegisterPreservesLease() {
        store.registerOrUpdate(register(42L, "order-summary", "A", 1L, 0b0001));
        LocalDateTime now = LocalDateTime.now();
        TaskClaim claim = store.claim("order-summary", "worker-1", 60, now, null);
        assertTrue(claim.task().isPresent());
        String leaseToken = claim.getLeaseToken();
        long claimedRevision = claim.getClaimedRevision();

        // 在途期间新事件到达：合并版本/Scope/递增 Revision，但任务保持 CLAIMED、租约不动
        ProjectionTask merged = store.registerOrUpdate(register(42L, "order-summary", "A", 9L, 0b0100));
        assertEquals(TaskStatus.CLAIMED, merged.getTaskStatus(), "在途登记不得打断租约");
        assertEquals("worker-1", merged.getClaimOwner());

        // 合并推进 Revision 后，旧令牌按旧 Revision 完成应被 CAS 拒绝（任务需重投影）
        boolean completed = store.complete(claim.task().get().getId(), leaseToken,
                "worker-1", claimedRevision);
        assertFalse(completed, "Revision 已被合并推进，旧令牌不得完成");
    }

    @Test
    @DisplayName("终态查询：markFailed/markDead 后可按状态检索")
    void findByStatusReturnsTerminalStates() {
        store.registerOrUpdate(register(42L, "order-summary", "A", 1L, 0b0001));
        LocalDateTime now = LocalDateTime.now();
        TaskClaim claim = store.claim("order-summary", "worker-1", 60, now, null);
        assertTrue(claim.task().isPresent());

        assertTrue(store.markFailed(claim.task().get().getId(), claim.getLeaseToken(), "WRITE_TIMEOUT", "summary"));
        assertEquals(1, store.findByStatus("order-summary", TaskStatus.FAILED, 10).size());
        // markFailed 必须真正从 claimed 释放正确 member（修复前 HDEL 用未归一化 member 命中不到）
        assertFalse(redisTemplate.opsForHash().hasKey(
                "cdc:projection:claimed:order-summary", RedisProjectionKeys.member(42L, "A")),
                "markFailed 后应从 claimed 释放 member");

        // DEAD 前需重新领取，否则租约 token 已不匹配；直接复用前一步的 taskId 无法再标记。
        // 重新登记激活任务并领取后再标 DEAD。
        store.registerOrUpdate(register(42L, "order-summary", "A", 2L, 0b0010));
        TaskClaim reclaimedClaim = store.claim("order-summary", "worker-1", 60,
                LocalDateTime.now(), null);
        assertTrue(reclaimedClaim.task().isPresent());
        assertTrue(store.markDead(reclaimedClaim.task().get().getId(), reclaimedClaim.getLeaseToken()));
        assertEquals(1, store.findByStatus("order-summary", TaskStatus.DEAD, 10).size());
        assertTrue(store.findByStatus("order-summary", TaskStatus.FAILED, 10).isEmpty(),
                "DEAD 后不再出现在 FAILED 集合");
    }

    @Test
    @DisplayName("完成：Revision 未推进时 complete 返回 true 并标记 DONE")
    void completeSucceedsWhenRevisionUnchanged() {
        store.registerOrUpdate(register(42L, "order-summary", "A", 1L, 0b0001));
        LocalDateTime now = LocalDateTime.now();
        TaskClaim claim = store.claim("order-summary", "worker-1", 60, now, null);
        ProjectionTask t = claim.task().orElseThrow();
        boolean ok = store.complete(t.getId(), claim.getLeaseToken(), "worker-1", claim.getClaimedRevision());
        assertTrue(ok);
    }

    @Test
    @DisplayName("完成：Revision 推进后 complete 返回 false 保持待处理")
    void completeFailsWhenRevisionAdvanced() {
        store.registerOrUpdate(register(42L, "order-summary", "A", 1L, 0b0001));
        LocalDateTime now = LocalDateTime.now();
        TaskClaim claim = store.claim("order-summary", "worker-1", 60, now, null);
        ProjectionTask t = claim.task().orElseThrow();
        // 再次登记推进 Revision
        store.registerOrUpdate(register(42L, "order-summary", "A", 2L, 0b0010));
        boolean ok = store.complete(t.getId(), claim.getLeaseToken(), "worker-1", claim.getClaimedRevision());
        assertFalse(ok);
    }

    @Test
    @DisplayName("完成（关闭 TTL）：complete 仍兜底清理队列 member 与 idMap 反查索引")
    void completeCleansQueueMemberAndIdMapRegardlessOfDoneTtl() {
        store.setDoneTtlSeconds(0); // 关闭 TTL，验证索引清理不再依赖 TTL
        store.registerOrUpdate(register(42L, "order-summary", "A", 1L, 0b0001));
        LocalDateTime now = LocalDateTime.now();
        TaskClaim claim = store.claim("order-summary", "worker-1", 60, now, null);
        ProjectionTask t = claim.task().orElseThrow();
        String queueKey = "cdc:projection:queue:order-summary";
        String idMapKey = "cdc:projection:idmap";
        String taskKey = "cdc:projection:task:order-summary:42:A";
        String member = "42:A";

        // 模拟 claim 之后 member 仍残留在队列（旧版本未 ZREM / 异常路径 的兜底场景）
        redisTemplate.opsForZSet().add(queueKey, member, 1D);
        assertTrue(redisTemplate.opsForZSet().range(queueKey, 0, -1).contains(member));
        assertTrue(redisTemplate.opsForHash().hasKey(idMapKey, String.valueOf(t.getId())));

        boolean ok = store.complete(t.getId(), claim.getLeaseToken(), "worker-1", claim.getClaimedRevision());
        assertTrue(ok);

        assertFalse(redisTemplate.opsForZSet().range(queueKey, 0, -1).contains(member),
                "complete 必须兜底 ZREM 队列 member");
        assertFalse(redisTemplate.opsForHash().hasKey(idMapKey, String.valueOf(t.getId())),
                "complete 必须清理 idMap 反查索引（与 doneTtl 解耦）");
        // doneTtl=0：任务 Hash 仍保留（审计用途），但状态已 DONE
        assertEquals("DONE", redisTemplate.opsForHash().get(taskKey, "taskStatus"));
    }

    @Test
    @DisplayName("完成（默认 TTL）：complete 清理队列与 idMap，任务 Hash 带 TTL 过期")
    void completeWithDefaultTtlCleansIndexesAndExpiresTaskHash() {
        store.setDoneTtlSeconds(120);
        store.registerOrUpdate(register(42L, "order-summary", "A", 1L, 0b0001));
        LocalDateTime now = LocalDateTime.now();
        TaskClaim claim = store.claim("order-summary", "worker-1", 60, now, null);
        ProjectionTask t = claim.task().orElseThrow();
        String queueKey = "cdc:projection:queue:order-summary";
        String idMapKey = "cdc:projection:idmap";
        String taskKey = "cdc:projection:task:order-summary:42:A";
        String member = "42:A";

        redisTemplate.opsForZSet().add(queueKey, member, 1D);
        assertTrue(redisTemplate.opsForZSet().range(queueKey, 0, -1).contains(member));

        boolean ok = store.complete(t.getId(), claim.getLeaseToken(), "worker-1", claim.getClaimedRevision());
        assertTrue(ok);

        assertFalse(redisTemplate.opsForZSet().range(queueKey, 0, -1).contains(member),
                "complete 必须清理队列 member");
        assertFalse(redisTemplate.opsForHash().hasKey(idMapKey, String.valueOf(t.getId())),
                "complete 必须清理 idMap 反查索引");
        Long ttl = redisTemplate.getExpire(taskKey);
        assertTrue(ttl != null && ttl > 0 && ttl <= 120,
                "完成任务 Hash 应按 doneTtl 设置过期，实际 ttl=" + ttl);
    }

    @Test
    @DisplayName("退避重试：markRetry 后任务以正确 member 重新入队并可被再次领取")
    void markRetryBacksOff() {
        String queueKey = "cdc:projection:queue:order-summary";
        String claimedKey = "cdc:projection:claimed:order-summary";
        String member = RedisProjectionKeys.member(42L, "A");
        store.registerOrUpdate(register(42L, "order-summary", "A", 1L, 0b0001));
        LocalDateTime now = LocalDateTime.now();
        TaskClaim claim = store.claim("order-summary", "worker-1", 60, now, null);
        ProjectionTask t = claim.task().orElseThrow();
        LocalDateTime nextRetry = now.plusSeconds(5);
        boolean ok = store.markRetry(t.getId(), claim.getLeaseToken(), nextRetry, "DEP_UNRESOLVED", "upstream not ready");
        assertTrue(ok);

        // claimed 索引应释放正确 member，且不得残留带 projectionCode 前缀的脏项
        assertFalse(redisTemplate.opsForHash().hasKey(claimedKey, member), "重试后应释放 claimed member");
        assertFalse(redisTemplate.opsForHash().hasKey(claimedKey, "order-summary:" + member),
                "claimed 不得出现带 projectionCode 前缀的脏项");

        // 队列必须含正确格式 member（而不是带前缀的 member），到达重试时间后可被再次领取
        assertNotNull(redisTemplate.opsForZSet().score(queueKey, member), "队列应含正确格式 member");
        assertNull(redisTemplate.opsForZSet().score(queueKey, "order-summary:" + member),
                "队列不得出现带 projectionCode 前缀的 member");
        TaskClaim second = store.claim("order-summary", "worker-2", 60, nextRetry, null);
        assertTrue(second.task().isPresent(), "重试到期后任务应能被再次领取");
        assertEquals("worker-2", second.task().get().getClaimOwner());
    }

    @Test
    @DisplayName("标记失败：markFailed 返回 true")
    void markFailedSucceeds() {
        store.registerOrUpdate(register(42L, "order-summary", "A", 1L, 0b0001));
        LocalDateTime now = LocalDateTime.now();
        TaskClaim claim = store.claim("order-summary", "worker-1", 60, now, null);
        ProjectionTask t = claim.task().orElseThrow();
        boolean ok = store.markFailed(t.getId(), claim.getLeaseToken(), "TECHNICAL", "boom");
        assertTrue(ok);
    }

    @Test
    @DisplayName("标记废弃：markDead 返回 true")
    void markDeadSucceeds() {
        store.registerOrUpdate(register(42L, "order-summary", "A", 1L, 0b0001));
        LocalDateTime now = LocalDateTime.now();
        TaskClaim claim = store.claim("order-summary", "worker-1", 60, now, null);
        ProjectionTask t = claim.task().orElseThrow();
        boolean ok = store.markDead(t.getId(), claim.getLeaseToken());
        assertTrue(ok);
    }

    @Test
    @DisplayName("续租：renewLease 成功延长租约且不污染 claimed 索引")
    void renewLeaseSucceeds() {
        String claimedKey = "cdc:projection:claimed:order-summary";
        String member = RedisProjectionKeys.member(42L, "A");
        store.registerOrUpdate(register(42L, "order-summary", "A", 1L, 0b0001));
        LocalDateTime now = LocalDateTime.now();
        TaskClaim claim = store.claim("order-summary", "worker-1", 60, now, null);
        ProjectionTask t = claim.task().orElseThrow();
        boolean ok = store.renewLease(t.getId(), claim.getLeaseToken(), "worker-1", now.plusSeconds(120));
        assertTrue(ok);

        // claimed 只保留正确 member，不得新增带 projectionCode 前缀的脏项
        assertEquals(1, redisTemplate.opsForHash().size(claimedKey), "claimed 应只有一个 member");
        assertTrue(redisTemplate.opsForHash().hasKey(claimedKey, member), "claimed 应保留正确 member");
        assertFalse(redisTemplate.opsForHash().hasKey(claimedKey, "order-summary:" + member),
                "续租不得写入带 projectionCode 前缀的脏项");
    }

    @Test
    @DisplayName("重建排除：claim 跳过正在代次重建的聚合")
    void claimExcludesRebuildingAggregate() {
        store.registerOrUpdate(register(42L, "order-summary", "A", 1L, 0b0001));
        store.registerOrUpdate(register(42L, "order-summary", "B", 1L, 0b0001));
        LocalDateTime now = LocalDateTime.now();
        RebuildInflightProvider provider = (projectionCode, tenantId, aggregateId) -> "A".equals(aggregateId);
        TaskClaim claim = store.claim("order-summary", "worker-1", 60, now, provider);
        Optional<ProjectionTask> task = claim.task();
        assertTrue(task.isPresent());
        assertEquals("B", task.get().getAggregateId());
    }

    private static ProjectionRegister register(Long tenantId, String projectionCode, String aggregateId,
                                               Long requestedVersion, int dirtyScope) {
        return ProjectionRegister.builder()
                .tenantId(tenantId).projectionCode(projectionCode).aggregateId(aggregateId)
                .requestedVersion(requestedVersion).dirtyScope(dirtyScope).sourceType(SourceType.CDC)
                .build();
    }

    private static int freePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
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
}
