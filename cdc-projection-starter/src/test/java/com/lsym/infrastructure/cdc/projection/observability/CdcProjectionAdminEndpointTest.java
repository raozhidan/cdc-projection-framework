package com.lsym.infrastructure.cdc.projection.observability;

import com.lsym.infrastructure.cdc.projection.enums.SourceType;
import com.lsym.infrastructure.cdc.projection.enums.TaskStatus;
import com.lsym.infrastructure.cdc.projection.model.DirtyScope;
import com.lsym.infrastructure.cdc.projection.model.ProjectionTask;
import com.lsym.infrastructure.cdc.projection.runtime.ProjectionTaskReplayer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * {@link CdcProjectionAdminEndpoint} 运维管理端点单元测试。
 *
 * <p>覆盖：非法状态返回 400、列表只暴露受控字段（不含错误原文）、
 * 默认状态为 DEAD、批量上限收敛、重放返回条数、构造参数校验。</p>
 *
 * @author lsym
 */
class CdcProjectionAdminEndpointTest {

    private static final String CODE = "order-summary";

    /**
     * 端点配置的单次最大条数
     */
    private static final int CONFIGURED_MAX_LIMIT = 50;

    private ProjectionTaskReplayer replayer;
    private CdcProjectionAdminEndpoint endpoint;

    @BeforeEach
    void setUp() {
        replayer = mock(ProjectionTaskReplayer.class);
        endpoint = new CdcProjectionAdminEndpoint(replayer, CONFIGURED_MAX_LIMIT);
    }

    @AfterEach
    void tearDown() {
        reset(replayer);
    }

    /**
     * 构造一条死信任务。
     */
    private static ProjectionTask deadTask() {
        return ProjectionTask.builder()
                .id(100L)
                .tenantId(42L)
                .projectionCode(CODE)
                .aggregateId("A1")
                .requestedVersion(7L)
                .dirtyScope(DirtyScope.SCOPE_ALL)
                .taskRevision(3L)
                .taskStatus(TaskStatus.DEAD)
                .attemptCount(3)
                .techAttempts(11)
                .sourceType(SourceType.CDC)
                .lastErrorCode("E_PROJECTION_WRITE")
                .lastErrorSummary("脱敏错误摘要")
                .build();
    }

    @Test
    @DisplayName("列表：只支持 FAILED/DEAD，其它状态返回 400")
    void listRejectsUnsupportedStatus() {
        ResponseEntity<Map<String, Object>> response = endpoint.list(CODE, "PENDING", 10);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getBody()).containsEntry("error", "UNSUPPORTED_STATUS");
    }

    @Test
    @DisplayName("列表：状态大小写不敏感，默认上限取配置值")
    void listAcceptsLowerCaseStatusAndConfiguredLimit() {
        when(replayer.list(CODE, TaskStatus.DEAD, CONFIGURED_MAX_LIMIT)).thenReturn(List.of(deadTask()));

        ResponseEntity<Map<String, Object>> response = endpoint.list(CODE, "dead", null);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody())
                .containsEntry("projectionCode", CODE)
                .containsEntry("status", "DEAD")
                .containsEntry("limit", CONFIGURED_MAX_LIMIT);
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> tasks = (List<Map<String, Object>>) response.getBody().get("tasks");
        assertThat(tasks).hasSize(1);
        assertThat(tasks.get(0))
                .containsEntry("taskId", 100L)
                .containsEntry("tenantId", 42L)
                .containsEntry("aggregateId", "A1")
                .containsEntry("taskStatus", "DEAD")
                .containsEntry("techAttempts", 11)
                .containsEntry("lastErrorCode", "E_PROJECTION_WRITE");
        assertThat(tasks.get(0)).doesNotContainKey("lastErrorSummary");
    }

    @Test
    @DisplayName("列表：请求上限超过实现侧上限时收敛到 500")
    void listClampsLimitToImplementationMaximum() {
        when(replayer.list(CODE, TaskStatus.DEAD, ProjectionTaskReplayer.MAX_LIMIT)).thenReturn(List.of());

        ResponseEntity<Map<String, Object>> response = endpoint.list(CODE, "DEAD", 9999);

        assertThat(response.getBody()).containsEntry("limit", ProjectionTaskReplayer.MAX_LIMIT);
        verify(replayer).list(CODE, TaskStatus.DEAD, ProjectionTaskReplayer.MAX_LIMIT);
    }

    @Test
    @DisplayName("重放：返回实际重放条数")
    void replayReturnsCount() {
        when(replayer.replay(CODE, TaskStatus.FAILED, CONFIGURED_MAX_LIMIT)).thenReturn(3);

        ResponseEntity<Map<String, Object>> response = endpoint.replay(CODE, "FAILED", null);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody())
                .containsEntry("projectionCode", CODE)
                .containsEntry("status", "FAILED")
                .containsEntry("replayed", 3);
    }

    @Test
    @DisplayName("重放：非法状态返回 400 且不调用重放器")
    void replayRejectsUnsupportedStatus() {
        ResponseEntity<Map<String, Object>> response = endpoint.replay(CODE, "DONE", 10);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getBody()).containsEntry("error", "UNSUPPORTED_STATUS");
        verify(replayer, never()).replay(anyString(), any(TaskStatus.class), anyInt());
    }

    @Test
    @DisplayName("构造参数：重放器为空时快速失败")
    void rejectsNullReplayer() {
        assertThatThrownBy(() -> new CdcProjectionAdminEndpoint(null, 10))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
