package com.lsym.infrastructure.cdc.projection.runtime;

import com.lsym.infrastructure.cdc.projection.enums.SourceType;
import com.lsym.infrastructure.cdc.projection.enums.TaskStatus;
import com.lsym.infrastructure.cdc.projection.model.DirtyScope;
import com.lsym.infrastructure.cdc.projection.model.ProjectionRegister;
import com.lsym.infrastructure.cdc.projection.model.ProjectionTask;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTaskStore;
import com.lsym.infrastructure.cdc.projection.spi.ProjectionTrigger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.List;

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
 * {@link ProjectionTaskReplayer} 失败 / 死信任务重放器单元测试。
 *
 * <p>覆盖：只允许 FAILED/DEAD 状态、重放改写为 REPAIR + SCOPE_ALL 并保留版本、
 * 状态漂移时跳过、批量上限收敛、空结果不触发扫描、构造参数校验。</p>
 *
 * @author lsym
 */
class ProjectionTaskReplayerTest {

    private static final String CODE = "order-summary";

    private ProjectionTaskStore taskStore;
    private ProjectionTrigger trigger;
    private ProjectionTaskReplayer replayer;

    @BeforeEach
    void setUp() {
        taskStore = mock(ProjectionTaskStore.class);
        trigger = mock(ProjectionTrigger.class);
        replayer = new ProjectionTaskReplayer(taskStore, trigger);
    }

    @AfterEach
    void tearDown() {
        reset(taskStore, trigger);
    }

    /**
     * 构造一条指定状态的任务。
     */
    private static ProjectionTask task(String aggregateId, TaskStatus status) {
        return ProjectionTask.builder()
                .id(100L)
                .tenantId(42L)
                .projectionCode(CODE)
                .aggregateId(aggregateId)
                .requestedVersion(7L)
                .dirtyScope(DirtyScope.SCOPE_ALL)
                .taskRevision(3L)
                .taskStatus(status)
                .attemptCount(3)
                .techAttempts(11)
                .sourceType(SourceType.CDC)
                .lastErrorCode("E_PROJECTION_WRITE")
                .build();
    }

    @Test
    @DisplayName("只允许重放 FAILED/DEAD，其它状态直接拒绝")
    void rejectsNonReplayableStatus() {
        assertThatThrownBy(() -> replayer.list(CODE, TaskStatus.PENDING, 10))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("FAILED/DEAD");
        assertThatThrownBy(() -> replayer.replay(CODE, TaskStatus.CLAIMED, 10))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("FAILED/DEAD");
    }

    @Test
    @DisplayName("缺少投影编码时直接拒绝")
    void rejectsBlankProjectionCode() {
        assertThatThrownBy(() -> replayer.list(" ", TaskStatus.DEAD, 10))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("projectionCode");
        assertThatThrownBy(() -> replayer.replay(null, TaskStatus.DEAD, 10))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("projectionCode");
    }

    @Test
    @DisplayName("批量重放把任务改写为 REPAIR + SCOPE_ALL 并触发一次扫描")
    void replayRegistersRepairWithAllScope() {
        when(taskStore.findByStatus(CODE, TaskStatus.DEAD, 50))
                .thenReturn(List.of(task("A1", TaskStatus.DEAD), task("A2", TaskStatus.DEAD)));

        int replayed = replayer.replay(CODE, TaskStatus.DEAD, 50);

        assertThat(replayed).isEqualTo(2);
        ArgumentCaptor<ProjectionRegister> captor = ArgumentCaptor.forClass(ProjectionRegister.class);
        verify(taskStore, times(2)).registerOrUpdate(captor.capture());
        ProjectionRegister register = captor.getAllValues().get(0);
        assertThat(register.getProjectionCode()).isEqualTo(CODE);
        assertThat(register.getTenantId()).isEqualTo(42L);
        assertThat(register.getAggregateId()).isEqualTo("A1");
        assertThat(register.getRequestedVersion()).isEqualTo(7L);
        assertThat(register.getDirtyScope()).isEqualTo(DirtyScope.SCOPE_ALL);
        assertThat(register.getSourceType()).isEqualTo(SourceType.REPAIR);
        verify(trigger, times(1)).triggerScan(CODE);
    }

    @Test
    @DisplayName("列表查询期间状态已漂移的任务被跳过，全部跳过时不触发扫描")
    void skipsTaskWhoseStatusChanged() {
        when(taskStore.findByStatus(CODE, TaskStatus.DEAD, 50))
                .thenReturn(List.of(task("A1", TaskStatus.PENDING)));

        int replayed = replayer.replay(CODE, TaskStatus.DEAD, 50);

        assertThat(replayed).isZero();
        verify(taskStore, never()).registerOrUpdate(any(ProjectionRegister.class));
        verify(trigger, never()).triggerScan(anyString());
    }

    @Test
    @DisplayName("存储无终态任务时不登记、不触发扫描")
    void emptyResultDoesNothing() {
        when(taskStore.findByStatus(CODE, TaskStatus.FAILED, 50)).thenReturn(List.of());

        assertThat(replayer.replay(CODE, TaskStatus.FAILED, 50)).isZero();
        verify(taskStore, never()).registerOrUpdate(any(ProjectionRegister.class));
        verify(trigger, never()).triggerScan(anyString());
    }

    @Test
    @DisplayName("存储返回 null 时列表为空而非抛异常")
    void nullStoreResultReturnsEmptyList() {
        when(taskStore.findByStatus(CODE, TaskStatus.DEAD, 10)).thenReturn(null);

        assertThat(replayer.list(CODE, TaskStatus.DEAD, 10)).isEmpty();
    }

    @Test
    @DisplayName("批量上限收敛：非正数取默认 100，超大取上限 500")
    void normalizesLimit() {
        replayer.list(CODE, TaskStatus.DEAD, 0);
        verify(taskStore).findByStatus(CODE, TaskStatus.DEAD, ProjectionTaskReplayer.DEFAULT_LIMIT);

        replayer.list(CODE, TaskStatus.DEAD, 9999);
        verify(taskStore).findByStatus(CODE, TaskStatus.DEAD, ProjectionTaskReplayer.MAX_LIMIT);
    }

    @Test
    @DisplayName("单任务重放：null 返回 false，关键字段缺失返回 false")
    void singleReplayRejectsInvalidTask() {
        assertThat(replayer.replay(null)).isFalse();

        ProjectionTask missingAggregate = ProjectionTask.builder()
                .id(1L).tenantId(42L).projectionCode(CODE).aggregateId(" ")
                .taskStatus(TaskStatus.DEAD).build();
        assertThat(replayer.replay(missingAggregate)).isFalse();

        verify(taskStore, never()).registerOrUpdate(any(ProjectionRegister.class));
    }

    @Test
    @DisplayName("重放器缺少任务存储时快速失败")
    void rejectsNullStore() {
        assertThatThrownBy(() -> new ProjectionTaskReplayer(null, trigger))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("未提供扫描触发 SPI 时重放仍登记成功（依赖周期保底扫描）")
    void worksWithoutTrigger() {
        ProjectionTaskReplayer noTriggerReplayer = new ProjectionTaskReplayer(taskStore, null);
        when(taskStore.findByStatus(CODE, TaskStatus.DEAD, 10))
                .thenReturn(List.of(task("A1", TaskStatus.DEAD)));

        assertThat(noTriggerReplayer.replay(CODE, TaskStatus.DEAD, 10)).isEqualTo(1);
        verify(taskStore, times(1)).registerOrUpdate(any(ProjectionRegister.class));
    }
}
