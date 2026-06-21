package com.inventory.service.batch;

import com.inventory.domain.entity.BatchJobStatus;
import com.inventory.domain.entity.ChunkErrorLog;
import com.inventory.domain.repository.BatchJobStatusRepository;
import com.inventory.domain.repository.ChunkErrorLogRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.*;
import org.springframework.batch.core.explore.JobExplorer;
import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.batch.core.launch.JobOperator;
import org.springframework.batch.core.repository.JobExecutionAlreadyRunningException;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import javax.sql.DataSource;
import java.time.LocalDateTime;
import java.util.*;

/**
 * 배치 Job 실행 서비스
 *
 * 오류 대응 기능:
 *  1. Spring Batch 실패 Job 재시작 (마지막 커밋 청크 이후부터)
 *  2. JDBC Batch 아카이브 청크별 롤백 (오류 청크만 건너뛰고 계속)
 *  3. 오류 로그 조회 및 수동 해결 처리
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class BatchJobService {

    @Qualifier("asyncJobLauncher")
    private final JobLauncher asyncJobLauncher;

    private final Job stockBulkImportJob;
    private final JobExplorer jobExplorer;
    private final JobRepository jobRepository;
    private final DataSource dataSource;
    private final BatchJobStatusRepository batchJobStatusRepository;
    private final ChunkErrorLogRepository chunkErrorLogRepository;

    // ─────────────────────────────────────────────────
    // Job 실행
    // ─────────────────────────────────────────────────

    /**
     * CSV 파일 기반 대량 재고 처리 Job 실행 (비동기)
     * API 호출 즉시 Job ID 반환 → 백그라운드 실행
     */
    public Long launchStockImportJob(String filePath, int chunkSize) throws Exception {
        JobParameters params = new JobParametersBuilder()
                .addString("filePath", filePath)
                .addLong("chunkSize", (long) chunkSize)
                .addLong("runAt", System.currentTimeMillis())
                .toJobParameters();

        try {
            JobExecution execution = asyncJobLauncher.run(stockBulkImportJob, params);
            log.info("[Batch] Job 시작: executionId={}, filePath={}", execution.getId(), filePath);
            return execution.getId();
        } catch (JobExecutionAlreadyRunningException e) {
            throw new IllegalStateException("이미 실행 중인 Job이 있습니다.");
        }
    }

    /**
     * 실패한 Job 재시작
     *
     * [Spring Batch 재시작 메커니즘]
     * - BATCH_JOB_EXECUTION 테이블에 이전 실행 이력이 남아 있어야 함
     * - 동일한 JobParameters로 재실행하면 Spring Batch가 자동으로 이전 상태 복구
     * - Reader의 saveState=true 설정으로 마지막으로 읽은 줄(offset)이 저장됨
     * - 재시작 시 저장된 offset부터 읽기 재개 → 이미 커밋된 청크는 재처리 안 함
     *
     * 재시작 가능 조건:
     *   - BatchStatus = FAILED 또는 STOPPED
     *   - ABANDONED 상태는 재시작 불가 (수동 abandon 처리된 경우)
     */
    public Long restartFailedJob(Long failedExecutionId) throws Exception {
        JobExecution failedExecution = jobExplorer.getJobExecution(failedExecutionId);
        if (failedExecution == null) {
            throw new IllegalArgumentException("존재하지 않는 Job 실행 ID: " + failedExecutionId);
        }

        BatchStatus status = failedExecution.getStatus();
        if (status != BatchStatus.FAILED && status != BatchStatus.STOPPED) {
            throw new IllegalStateException(
                    String.format("재시작 불가능한 상태: %s (FAILED 또는 STOPPED만 재시작 가능)", status));
        }

        // 실패 상태를 STOPPED로 변경 (Spring Batch 재시작 전 필수)
        failedExecution.setStatus(BatchStatus.STOPPED);
        failedExecution.setExitStatus(ExitStatus.STOPPED);
        jobRepository.update(failedExecution);

        // 동일 파라미터로 재실행 → Spring Batch가 이전 실행 이력 감지하고 재개
        JobParameters originalParams = failedExecution.getJobParameters();
        JobExecution newExecution = asyncJobLauncher.run(stockBulkImportJob, originalParams);

        // 도메인 이력에 재시작 연결 기록
        batchJobStatusRepository.findBySpringBatchJobExecutionId(newExecution.getId())
                .ifPresent(record -> {
                    record.markRestarted(failedExecutionId);
                    batchJobStatusRepository.save(record);
                });

        log.info("[Batch 재시작] 이전 executionId={} → 새 executionId={}", failedExecutionId, newExecution.getId());
        return newExecution.getId();
    }

    // ─────────────────────────────────────────────────
    // Job 상태 조회
    // ─────────────────────────────────────────────────

    public Map<String, Object> getJobStatus(Long executionId) {
        JobExecution execution = jobExplorer.getJobExecution(executionId);
        if (execution == null) {
            throw new IllegalArgumentException("존재하지 않는 Job 실행 ID: " + executionId);
        }

        long skipCount  = execution.getStepExecutions().stream().mapToLong(StepExecution::getSkipCount).sum();
        long retryCount = execution.getStepExecutions().stream().mapToLong(StepExecution::getRollbackCount).sum();

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("executionId", executionId);
        result.put("status", execution.getStatus().name());
        result.put("startTime", execution.getStartTime());
        result.put("endTime", execution.getEndTime());
        result.put("totalRead",     execution.getStepExecutions().stream().mapToLong(StepExecution::getReadCount).sum());
        result.put("totalWrite",    execution.getStepExecutions().stream().mapToLong(StepExecution::getWriteCount).sum());
        result.put("totalSkip",     skipCount);
        result.put("totalRollback", retryCount);
        result.put("exitStatus",    execution.getExitStatus().getExitCode());
        result.put("restartable",   execution.getStatus() == BatchStatus.FAILED || execution.getStatus() == BatchStatus.STOPPED);

        // 오류 상세 (실패한 경우)
        if (!execution.getAllFailureExceptions().isEmpty()) {
            result.put("errors", execution.getAllFailureExceptions().stream()
                    .map(Throwable::getMessage).toList());
        }

        // 스킵/롤백 기록 조회
        long errorCount = chunkErrorLogRepository.countByJobExecutionIdAndHandling(
                executionId, ChunkErrorLog.ErrorHandling.SKIPPED);
        result.put("skippedRecordCount", errorCount);

        return result;
    }

    public List<Map<String, Object>> getFailedJobs() {
        return batchJobStatusRepository
                .findByStatusOrderByCreatedAtDesc(BatchJobStatus.JobRunStatus.FAILED)
                .stream()
                .map(s -> {
                    Map<String, Object> m = new LinkedHashMap<>();
                    m.put("id", s.getId());
                    m.put("springBatchExecutionId", s.getSpringBatchJobExecutionId());
                    m.put("jobName", s.getJobName());
                    m.put("filePath", s.getFilePath());
                    m.put("totalRead", s.getTotalReadCount());
                    m.put("totalWrite", s.getTotalWriteCount());
                    m.put("totalSkip", s.getTotalSkipCount());
                    m.put("totalRollback", s.getTotalRollbackCount());
                    m.put("lastErrorMessage", s.getLastErrorMessage());
                    m.put("startedAt", s.getStartedAt());
                    m.put("completedAt", s.getCompletedAt());
                    m.put("restartedFromExecutionId", s.getRestartedFromExecutionId());
                    return m;
                }).toList();
    }

    public List<ChunkErrorLog> getChunkErrors(Long executionId) {
        return chunkErrorLogRepository.findByJobExecutionIdOrderByCreatedAtAsc(executionId);
    }

    public List<ChunkErrorLog> getUnresolvedErrors() {
        return chunkErrorLogRepository.findByResolvedFalseOrderByCreatedAtDesc();
    }

    @Transactional
    public void resolveErrorLog(Long errorLogId, String note) {
        chunkErrorLogRepository.findById(errorLogId).ifPresentOrElse(
                log -> {
                    log.markResolved(note);
                    chunkErrorLogRepository.save(log);
                },
                () -> { throw new IllegalArgumentException("오류 로그를 찾을 수 없습니다: " + errorLogId); }
        );
    }

    // ─────────────────────────────────────────────────
    // JDBC Batch 아카이브 (청크별 롤백 + 계속 진행)
    //
    // Spring Batch 없이 직접 JDBC Batch로 처리할 때의 오류 처리 전략:
    //   - 청크 단위로 트랜잭션을 직접 관리
    //   - 하나의 청크가 실패해도 전체를 포기하지 않고 다음 청크로 계속
    //   - 실패한 청크는 ChunkErrorLog에 기록 → 수동 재처리 가능
    // ─────────────────────────────────────────────────

    public Map<String, Object> archiveOldTransactions(LocalDateTime before, int chunkSize) {
        JdbcTemplate jdbcTemplate = new JdbcTemplate(dataSource);
        long totalArchived = 0;
        long totalFailed = 0;
        long lastId = 0;
        int chunkIndex = 0;

        log.info("[JDBC Batch Archive] 시작: before={}, chunkSize={}", before, chunkSize);

        while (true) {
            // 1. 대상 ID 조회 (커서 기반 페이징 → 메모리에 chunkSize만큼만 올라옴)
            String selectSql = "SELECT id FROM stock_transactions WHERE id > ? AND created_at < ? ORDER BY id ASC LIMIT ?";
            List<Long> ids = jdbcTemplate.queryForList(selectSql, Long.class, lastId, before, chunkSize);
            if (ids.isEmpty()) break;

            chunkIndex++;
            long chunkStart = ids.get(0);
            long chunkEnd   = ids.get(ids.size() - 1);

            // 2. 청크 단위 처리 (실패해도 다음 청크로 계속)
            boolean chunkSuccess = processArchiveChunk(jdbcTemplate, ids, chunkIndex, chunkStart, chunkEnd);

            if (chunkSuccess) {
                totalArchived += ids.size();
                log.debug("[Archive] 청크 {} 완료: {}건 (id: {}~{})", chunkIndex, ids.size(), chunkStart, chunkEnd);
            } else {
                totalFailed += ids.size();
                // 실패 청크는 건너뛰고 다음 청크 진행 (lastId를 chunkEnd로 진행)
                log.warn("[Archive] 청크 {} 실패: 건너뜀 (id: {}~{})", chunkIndex, chunkStart, chunkEnd);
            }

            lastId = chunkEnd;
        }

        log.info("[JDBC Batch Archive] 완료: 성공={}건, 실패(건너뜀)={}건, 총 {}청크",
                totalArchived, totalFailed, chunkIndex);

        return Map.of(
                "archivedCount", totalArchived,
                "failedCount", totalFailed,
                "totalChunks", (long) chunkIndex
        );
    }

    /**
     * 단일 청크 아카이브 처리
     * 내부적으로 별도 트랜잭션으로 처리하여 이 메서드의 실패가 전체에 영향주지 않도록 분리.
     *
     * @return true: 청크 처리 성공, false: 실패(롤백됨)
     */
    private boolean processArchiveChunk(JdbcTemplate jdbcTemplate, List<Long> ids,
                                        int chunkIndex, long chunkStart, long chunkEnd) {
        try {
            // INSERT INTO archive SELECT ...
            String archiveSql = "INSERT INTO stock_transactions_archive SELECT * FROM stock_transactions WHERE id = ?";
            jdbcTemplate.batchUpdate(archiveSql, ids, ids.size(), (ps, id) -> ps.setLong(1, id));

            // DELETE 원본
            String deleteSql = "DELETE FROM stock_transactions WHERE id = ?";
            jdbcTemplate.batchUpdate(deleteSql, ids, ids.size(), (ps, id) -> ps.setLong(1, id));

            return true;

        } catch (Exception e) {
            /*
             * 청크 단위 롤백:
             * JDBC 직접 처리이므로 DataSourceTransactionManager가 관여하지 않음.
             * jdbcTemplate의 batchUpdate는 각 batchUpdate 호출이 auto-commit 또는
             * 외부 트랜잭션에 따름.
             *
             * 실무에서는 @Transactional(propagation = REQUIRES_NEW)을 붙인
             * 별도 @Service 메서드로 분리하여 청크 단위 트랜잭션을 명시적으로 보장.
             * (이 예제에서는 개념 설명을 위해 try-catch로 표현)
             */
            log.error("[Archive] 청크 {} 롤백: id={}~{}, 원인={}", chunkIndex, chunkStart, chunkEnd, e.getMessage());

            // 실패 청크를 ChunkErrorLog에 기록 (수동 재처리 용도)
            ChunkErrorLog errorLog = ChunkErrorLog.builder()
                    .jobExecutionId(-1L)   // JDBC 직접 처리는 Spring Batch executionId 없음
                    .stepName("jdbcBatchArchive")
                    .sku("CHUNK_" + chunkIndex)
                    .rawData(String.format("idRange=%d~%d, size=%d", chunkStart, chunkEnd, ids.size()))
                    .errorType(e.getClass().getSimpleName())
                    .errorMessage(e.getMessage())
                    .handling(ChunkErrorLog.ErrorHandling.ROLLBACK)
                    .build();
            chunkErrorLogRepository.save(errorLog);

            return false;
        }
    }
}
