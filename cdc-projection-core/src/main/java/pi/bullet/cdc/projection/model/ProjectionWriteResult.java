package pi.bullet.cdc.projection.model;

/**
 * QueryWriter 写读表的结果与 CAS 判定。
 *
 * @author bullet
 */
public class ProjectionWriteResult {
    /**
     * 写入判定结果
     */
    private final ProjectionWriteOutcome outcome;
    /**
     * 技术失败时的标准错误码（脱敏，非必填）
     */
    private final String errorCode;

    private ProjectionWriteResult(ProjectionWriteOutcome outcome, String errorCode) {
        this.outcome = outcome;
        this.errorCode = errorCode;
    }

    /**
     * 应用成功或已存在更新结果。
     *
     * @return 写入结果
     */
    public static ProjectionWriteResult applied() {
        return new ProjectionWriteResult(ProjectionWriteOutcome.APPLIED, null);
    }

    /**
     * 幂等成功或无操作（水位等于已应用值）。
     *
     * @return 写入结果
     */
    public static ProjectionWriteResult idempotent() {
        return new ProjectionWriteResult(ProjectionWriteOutcome.IDEMPOTENT, null);
    }

    /**
     * 旧水位或旧 Epoch 被拒绝，不得覆盖。
     *
     * @return 写入结果
     */
    public static ProjectionWriteResult staleRejected() {
        return new ProjectionWriteResult(ProjectionWriteOutcome.STALE_REJECTED, null);
    }

    /**
     * 技术失败，保留任务并进入重试。
     *
     * @param errorCode 标准错误码（脱敏）
     * @return 写入结果
     */
    public static ProjectionWriteResult technicalFailure(String errorCode) {
        return new ProjectionWriteResult(ProjectionWriteOutcome.TECHNICAL_FAILURE, errorCode);
    }

    /**
     * 判断写入是否已成功应用（含幂等成功）。
     *
     * @return true 表示可完成任务
     */
    public boolean isApplied() {
        return outcome == ProjectionWriteOutcome.APPLIED || outcome == ProjectionWriteOutcome.IDEMPOTENT;
    }

    /**
     * 写入判定结果
     */
    public ProjectionWriteOutcome getOutcome() {
        return this.outcome;
    }

    /**
     * 技术失败时的标准错误码（脱敏，非必填）
     */
    public String getErrorCode() {
        return this.errorCode;
    }
}
