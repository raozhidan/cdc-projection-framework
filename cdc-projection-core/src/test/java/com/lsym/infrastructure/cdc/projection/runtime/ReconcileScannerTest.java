package com.lsym.infrastructure.cdc.projection.runtime;

import com.lsym.infrastructure.cdc.projection.enums.SourceType;
import com.lsym.infrastructure.cdc.projection.model.AggregateRef;
import com.lsym.infrastructure.cdc.projection.model.DirtyScope;
import com.lsym.infrastructure.cdc.projection.model.ProjectionRegister;
import com.lsym.infrastructure.cdc.projection.model.ReconcileBatch;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTaskStore;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTrigger;
import com.lsym.infrastructure.cdc.projection.spi.ReconcileCandidateProvider;
import com.lsym.infrastructure.cdc.projection.spi.ReconcileChecker;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * {@link ReconcileScanner} 对账扫描器单元测试。
 *
 * <p>覆盖：仅登记存在差异的候选、无差异不登记、单轮登记预算耗尽不推进游标、
 * 批内游标推进、单候选检查异常隔离、候选拉取异常本轮跳过、构造参数校验。</p>
 *
 * @author lsym
 */
class ReconcileScannerTest {

    private static final String CODE = "order-summary";

    private ProjectionTaskStore taskStore;
    private ProjectionTrigger trigger;
    private CdcProjectionMetrics metrics;

    @BeforeEach
    void setUp() {
        taskStore = mock(ProjectionTaskStore.class);
        trigger = mock(ProjectionTrigger.class);
        metrics = mock(CdcProjectionMetrics.class);
    }

    @AfterEach
    void tearDown() {
        reset(taskStore, trigger, metrics);
    }

    /**
     * 构造运行参数：关闭首次延迟，指定批大小与单轮预算。
     */
    private static ReconcileOptions options(int batchSize, int budget) {
        return ReconcileOptions.builder()
                .initialDelayMillis(0L)
                .scanIntervalMillis(60_000L)
                .batchSize(batchSize)
                .maxRegistrationsPerRound(budget)
                .build();
    }

    private ReconcileScanner scanner(ReconcileCandidateProvider provider, ReconcileChecker checker,
                                     ReconcileOptions options) {
        return new ReconcileScanner(CODE, provider, checker, taskStore, trigger, options, metrics);
    }

    @Test
    @DisplayName("只为存在差异的候选登记 SCOPE_ALL / RECONCILE 任务，并触发一次扫描")
    void registersOnlyCandidatesWithDiff() {
        FakeProvider provider = new FakeProvider(new ReconcileBatch(List.of(
                new AggregateRef(42L, "A1"),
                new AggregateRef(42L, "A2")), null));
        FakeChecker checker = new FakeChecker(Map.of("A1", "query 缺少根行"));

        int registered = scanner(provider, checker, options(10, 100)).scanOnce();

        assertThat(registered).isEqualTo(1);
        ArgumentCaptor<ProjectionRegister> captor = ArgumentCaptor.forClass(ProjectionRegister.class);
        verify(taskStore, times(1)).registerOrUpdate(captor.capture());
        ProjectionRegister register = captor.getValue();
        assertThat(register.getProjectionCode()).isEqualTo(CODE);
        assertThat(register.getTenantId()).isEqualTo(42L);
        assertThat(register.getAggregateId()).isEqualTo("A1");
        assertThat(register.getDirtyScope()).isEqualTo(DirtyScope.SCOPE_ALL);
        assertThat(register.getSourceType()).isEqualTo(SourceType.RECONCILE);
        verify(metrics, times(1)).reconciled(CODE);
        verify(trigger, times(1)).triggerScan(CODE);
    }

    @Test
    @DisplayName("全部候选无差异时不登记、不触发扫描")
    void noDiffRegistersNothing() {
        FakeProvider provider = new FakeProvider(new ReconcileBatch(List.of(
                new AggregateRef(42L, "A1"),
                new AggregateRef(43L, "A2")), null));

        int registered = scanner(provider, new FakeChecker(Map.of()), options(10, 100)).scanOnce();

        assertThat(registered).isZero();
        verify(taskStore, never()).registerOrUpdate(any(ProjectionRegister.class));
        verify(trigger, never()).triggerScan(anyString());
    }

    @Test
    @DisplayName("单轮登记达到预算上限时提前结束，且游标不推进（下轮重扫同一批）")
    void budgetLimitsRoundAndKeepsCursor() {
        FakeProvider provider = new FakeProvider(new ReconcileBatch(List.of(
                new AggregateRef(42L, "A1"),
                new AggregateRef(42L, "A2"),
                new AggregateRef(42L, "A3")), "next"));
        FakeChecker checker = new FakeChecker(Map.of("A1", "d1", "A2", "d2", "A3", "d3"));
        ReconcileScanner scanner = scanner(provider, checker, options(10, 1));

        assertThat(scanner.scanOnce()).isEqualTo(1);
        assertThat(scanner.scanOnce()).isEqualTo(1);

        // 预算耗尽未推进游标：两次拉取都从头开始
        assertThat(provider.seenCursors).containsExactly((String) null, (String) null);
        verify(taskStore, times(2)).registerOrUpdate(any(ProjectionRegister.class));
    }

    @Test
    @DisplayName("批次处理完毕后推进游标，下一轮按新游标拉取")
    void cursorAdvancesAfterBatch() {
        FakeProvider provider = new FakeProvider(
                new ReconcileBatch(List.of(new AggregateRef(42L, "A1")), "c2"),
                new ReconcileBatch(List.of(new AggregateRef(42L, "A2")), null));
        FakeChecker checker = new FakeChecker(Map.of("A1", "d1", "A2", "d2"));
        ReconcileScanner scanner = scanner(provider, checker, options(10, 100));

        assertThat(scanner.scanOnce()).isEqualTo(1);
        assertThat(scanner.scanOnce()).isEqualTo(1);

        // 第二轮应带上一轮返回的游标；第三轮回到 null（遍历结束重新开始）
        assertThat(provider.seenCursors).containsExactly((String) null, "c2");
        scanner.scanOnce();
        assertThat(provider.seenCursors).containsExactly((String) null, "c2", (String) null);
    }

    @Test
    @DisplayName("单个候选检查异常只跳过该候选，不影响同批其余候选")
    void checkerExceptionSkipsCandidateOnly() {
        FakeProvider provider = new FakeProvider(new ReconcileBatch(List.of(
                new AggregateRef(42L, "BAD"),
                new AggregateRef(42L, "A2")), null));
        FakeChecker checker = new FakeChecker(Map.of("A2", "d2"));
        checker.throwing.add("BAD");

        int registered = scanner(provider, checker, options(10, 100)).scanOnce();

        assertThat(registered).isEqualTo(1);
        ArgumentCaptor<ProjectionRegister> captor = ArgumentCaptor.forClass(ProjectionRegister.class);
        verify(taskStore, times(1)).registerOrUpdate(captor.capture());
        assertThat(captor.getValue().getAggregateId()).isEqualTo("A2");
    }

    @Test
    @DisplayName("候选拉取异常时本轮跳过且游标保持不动")
    void fetchExceptionKeepsCursor() {
        FakeProvider provider = new FakeProvider(new ReconcileBatch(List.of(new AggregateRef(42L, "A1")), "c2"));
        provider.throwing = true;
        ReconcileScanner scanner = scanner(provider, new FakeChecker(Map.of("A1", "d1")), options(10, 100));

        assertThat(scanner.scanOnce()).isZero();
        verify(taskStore, never()).registerOrUpdate(any(ProjectionRegister.class));
        assertThat(provider.seenCursors).containsExactly((String) null);
    }

    @Test
    @DisplayName("登记存储异常不中断本轮，返回已成功登记数")
    void storeExceptionDoesNotBreakRound() {
        FakeProvider provider = new FakeProvider(new ReconcileBatch(List.of(
                new AggregateRef(42L, "A1"),
                new AggregateRef(42L, "A2")), null));
        FakeChecker checker = new FakeChecker(Map.of("A1", "d1", "A2", "d2"));
        when(taskStore.registerOrUpdate(any(ProjectionRegister.class)))
                .thenThrow(new IllegalStateException("store down"))
                .thenReturn(null);

        int registered = scanner(provider, checker, options(10, 100)).scanOnce();

        assertThat(registered).isEqualTo(1);
        verify(trigger, times(1)).triggerScan(CODE);
    }

    @Test
    @DisplayName("构造参数缺失时快速失败")
    void rejectsMissingDependencies() {
        ReconcileCandidateProvider provider = new FakeProvider(ReconcileBatch.empty());
        ReconcileChecker checker = new FakeChecker(Map.of());

        assertThatThrownBy(() -> new ReconcileScanner(" ", provider, checker, taskStore, trigger, null, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ReconcileScanner(CODE, null, checker, taskStore, trigger, null, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ReconcileScanner(CODE, provider, null, taskStore, trigger, null, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ReconcileScanner(CODE, provider, checker, null, trigger, null, null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("未接入指标时不抛异常（退化为 noop）")
    void worksWithoutMetrics() {
        FakeProvider provider = new FakeProvider(new ReconcileBatch(List.of(new AggregateRef(42L, "A1")), null));
        FakeChecker checker = new FakeChecker(Map.of("A1", "d1"));

        int registered = new ReconcileScanner(CODE, provider, checker, taskStore, trigger, options(10, 100), null)
                .scanOnce();

        assertThat(registered).isEqualTo(1);
        verify(taskStore, times(1)).registerOrUpdate(any(ProjectionRegister.class));
    }

    /**
     * 记录调用游标的候选提供者测试替身。
     *
     * <p>按「游标链」建模：{@code cursor == null} 恒返回起始批次，
     * 从而真实反映「游标未推进则同批重取」的语义；
     * 后续批次用前一批的 nextCursor 作为键。</p>
     */
    private static final class FakeProvider implements ReconcileCandidateProvider {

        private final ReconcileBatch start;
        private final Map<String, ReconcileBatch> byCursor;
        private final List<String> seenCursors = new ArrayList<>();
        private boolean throwing;

        private FakeProvider(ReconcileBatch... chain) {
            this.start = chain[0];
            Map<String, ReconcileBatch> map = new HashMap<>();
            for (int i = 0; i < chain.length - 1; i++) {
                String key = chain[i].nextCursor();
                if (key != null && !key.isBlank()) {
                    map.put(key, chain[i + 1]);
                }
            }
            this.byCursor = map;
        }

        @Override
        public ReconcileBatch fetch(String projectionCode, String cursor, int limit) {
            seenCursors.add(cursor);
            if (throwing) {
                throw new IllegalStateException("provider down");
            }
            if (cursor == null) {
                return start;
            }
            ReconcileBatch next = byCursor.get(cursor);
            return next == null ? ReconcileBatch.empty() : next;
        }
    }

    /**
     * 按聚合标识返回差异描述的检查器测试替身。
     */
    private static final class FakeChecker implements ReconcileChecker {

        private final Map<String, String> diffs;
        private final Set<String> throwing = new HashSet<>();

        private FakeChecker(Map<String, String> diffs) {
            this.diffs = diffs;
        }

        @Override
        public String checkDiff(Long tenantId, String aggregateId) {
            if (throwing.contains(aggregateId)) {
                throw new IllegalStateException("checker down");
            }
            return diffs.get(aggregateId);
        }
    }
}
