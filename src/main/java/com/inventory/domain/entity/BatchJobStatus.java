package com.inventory.domain.entity;

import jakarta.persistence.*;
import lombok.*;
import org.springframework.data.annotation.CreatedDate;
import org.springframework.data.annotation.LastModifiedDate;
import org.springframework.data.jpa.domain.support.AuditingEntityListener;

import java.time.LocalDateTime;

/**
 * 배치 Job 실행 이력 엔티티
 *
 * Spring Batch 자체도 BATCH_JOB_EXECUTION 테이블에 이력을 저장하지만,
 * 운영 관점에서 도메인 전용 이력 테이블을 따로 관리하는 이유:
 *  - Spring Batch 메타 테이블은 내부 구조가 복잡해 직접 쿼리하기 어려움
 *  - 청크별 오류 상세, 재시도 횟수, 처리자 등 도메인 특화 정보 기록 필요
 *  - 운영 대시보드/알림 연동 시 단순한 스키마가 유리
 */
@Entity
@Table(name = "batch_job_status", indexes = {
        @Index(name = "idx_batch_job_name", columnList = "jobName"),
        @Index(name = "idx_batch_status", columnList = "status"),
        @Index(name = "idx_batch_created_at", columnList = "createdAt")
})
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
@EntityListeners(AuditingEntityListener.class)
public class BatchJobStatus {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, length = 100)
    private String jobName;

    private Long springBatchJobExecutionId;   // Spring Batch BATCH_JOB_EXECUTION.JOB_EXECUTION_ID 연결

    @Column(length = 500)
    private String filePath;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 20)
    private JobRunStatus status;

    private Long totalReadCount;
    private Long totalWriteCount;
    private Long totalSkipCount;
    private Long totalRetryCount;
    private Long totalRollbackCount;

    @Column(columnDefinition = "TEXT")
    private String lastErrorMessage;

    private LocalDateTime startedAt;
    private LocalDateTime completedAt;

    /** 재시작 시 이전 실행 ID 추적 (실패 → 재시작 체인) */
    private Long restartedFromExecutionId;

    @CreatedDate
    @Column(updatable = false)
    private LocalDateTime createdAt;

    @LastModifiedDate
    private LocalDateTime updatedAt;

    public enum JobRunStatus {
        RUNNING,    // 실행 중
        COMPLETED,  // 정상 완료
        FAILED,     // 실패 (재시작 가능)
        STOPPED,    // 수동 중단
        ABANDONED   // 포기 (재시작 불가)
    }

    @Builder
    public BatchJobStatus(String jobName, Long springBatchJobExecutionId,
                          String filePath, JobRunStatus status, LocalDateTime startedAt) {
        this.jobName = jobName;
        this.springBatchJobExecutionId = springBatchJobExecutionId;
        this.filePath = filePath;
        this.status = status;
        this.startedAt = startedAt;
        this.totalReadCount = 0L;
        this.totalWriteCount = 0L;
        this.totalSkipCount = 0L;
        this.totalRetryCount = 0L;
        this.totalRollbackCount = 0L;
    }

    public void updateCounts(long read, long write, long skip, long retry, long rollback) {
        this.totalReadCount = read;
        this.totalWriteCount = write;
        this.totalSkipCount = skip;
        this.totalRetryCount = retry;
        this.totalRollbackCount = rollback;
    }

    public void markCompleted(long read, long write, long skip, long retry, long rollback) {
        this.status = JobRunStatus.COMPLETED;
        this.completedAt = LocalDateTime.now();
        updateCounts(read, write, skip, retry, rollback);
    }

    public void markFailed(String errorMessage, long read, long write, long skip, long retry, long rollback) {
        this.status = JobRunStatus.FAILED;
        this.completedAt = LocalDateTime.now();
        this.lastErrorMessage = errorMessage != null && errorMessage.length() > 2000
                ? errorMessage.substring(0, 2000) : errorMessage;
        updateCounts(read, write, skip, retry, rollback);
    }

    public void markRestarted(Long previousExecutionId) {
        this.restartedFromExecutionId = previousExecutionId;
        this.status = JobRunStatus.RUNNING;
    }
}
