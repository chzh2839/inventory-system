package com.inventory.service.batch;

import com.inventory.domain.entity.BatchJobStatus;
import com.inventory.domain.entity.ChunkErrorLog;
import com.inventory.domain.repository.BatchJobStatusRepository;
import com.inventory.domain.repository.ChunkErrorLogRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.*;
import org.springframework.batch.core.annotation.*;
import org.springframework.batch.core.scope.context.ChunkContext;
import org.springframework.batch.item.Chunk;
import org.springframework.retry.RetryListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * 배치 처리 이벤트 리스너 모음
 *
 * Spring Batch 이벤트 흐름:
 *
 *   Job 시작 (@BeforeJob)
 *     └─ Step 시작 (@BeforeStep)
 *          └─ Chunk 시작 (@BeforeChunk)
 *               ├─ [정상] 읽기 → 처리 → 쓰기
 *               │       └── Retry 발생 시 (@OnRetryInRead/Process/Write)
 *               ├─ [스킵] @OnSkipInRead / @OnSkipInProcess / @OnSkipInWrite
 *               └─ [오류] @AfterChunkError → 해당 청크 롤백
 *          └─ Chunk 완료 (@AfterChunk)
 *     └─ Step 완료 (@AfterStep)
 *   Job 완료 (@AfterJob)
 *
 * 롤백 범위:
 *   - 청크 단위 트랜잭션이므로, 오류 발생 청크만 롤백
 *   - 이전에 커밋된 청크는 영향 없음
 *   - @AfterChunkError 에서 롤백 청크를 ChunkErrorLog에 기록
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class BatchItemListeners {

    private final BatchJobStatusRepository batchJobStatusRepository;
    private final ChunkErrorLogRepository chunkErrorLogRepository;

    // ─────────────────────────────────────────────────────────
    // Job 레벨 리스너
    // ─────────────────────────────────────────────────────────
    @Component
    @RequiredArgsConstructor
    public static class JobStatusListener implements JobExecutionListener {

        private final BatchJobStatusRepository batchJobStatusRepository;

        @Override
        public void beforeJob(JobExecution jobExecution) {
            // 도메인 이력 레코드 생성
            BatchJobStatus record = BatchJobStatus.builder()
                    .jobName(jobExecution.getJobInstance().getJobName())
                    .springBatchJobExecutionId(jobExecution.getId())
                    .filePath(jobExecution.getJobParameters().getString("filePath"))
                    .status(BatchJobStatus.JobRunStatus.RUNNING)
                    .startedAt(jobExecution.getStartTime())
                    .build();
            batchJobStatusRepository.save(record);

            log.info("[Job 시작] jobName={}, executionId={}, params={}",
                    jobExecution.getJobInstance().getJobName(),
                    jobExecution.getId(),
                    jobExecution.getJobParameters());
        }

        @Override
        public void afterJob(JobExecution jobExecution) {
            batchJobStatusRepository.findBySpringBatchJobExecutionId(jobExecution.getId())
                    .ifPresent(record -> {
                        long read     = sumCount(jobExecution, StepExecution::getReadCount);
                        long write    = sumCount(jobExecution, StepExecution::getWriteCount);
                        long skip     = sumCount(jobExecution, StepExecution::getSkipCount);
                        long retry    = sumCount(jobExecution, StepExecution::getRollbackCount); // retry 집계 근사치
                        long rollback = sumCount(jobExecution, StepExecution::getRollbackCount);

                        if (jobExecution.getStatus() == BatchStatus.COMPLETED) {
                            record.markCompleted(read, write, skip, retry, rollback);
                            log.info("[Job 완료] executionId={}, read={}, write={}, skip={}, rollback={}",
                                    jobExecution.getId(), read, write, skip, rollback);
                        } else {
                            String errMsg = jobExecution.getAllFailureExceptions().stream()
                                    .map(Throwable::getMessage)
                                    .findFirst().orElse("알 수 없는 오류");
                            record.markFailed(errMsg, read, write, skip, retry, rollback);
                            log.error("[Job 실패] executionId={}, status={}, error={}",
                                    jobExecution.getId(), jobExecution.getStatus(), errMsg);
                        }
                        batchJobStatusRepository.save(record);
                    });
        }

        private long sumCount(JobExecution je, java.util.function.ToLongFunction<StepExecution> fn) {
            return je.getStepExecutions().stream().mapToLong(fn).sum();
        }
    }

    // ─────────────────────────────────────────────────────────
    // Step 레벨 리스너
    // ─────────────────────────────────────────────────────────
    @Component
    public static class StepProgressListener implements StepExecutionListener {

        @Override
        public void beforeStep(StepExecution stepExecution) {
            log.info("[Step 시작] stepName={}, jobExecutionId={}",
                    stepExecution.getStepName(), stepExecution.getJobExecutionId());
        }

        @Override
        public ExitStatus afterStep(StepExecution stepExecution) {
            log.info("[Step 완료] stepName={}, read={}, write={}, skip={}, rollback={}, exitStatus={}",
                    stepExecution.getStepName(),
                    stepExecution.getReadCount(),
                    stepExecution.getWriteCount(),
                    stepExecution.getSkipCount(),
                    stepExecution.getRollbackCount(),
                    stepExecution.getExitStatus().getExitCode());
            return stepExecution.getExitStatus();
        }
    }

    // ─────────────────────────────────────────────────────────
    // Chunk 레벨 리스너
    // 핵심: @AfterChunkError 에서 롤백 청크 기록
    // ─────────────────────────────────────────────────────────
    @Component
    @RequiredArgsConstructor
    public static class ChunkRollbackListener implements ChunkListener {

        private final ChunkErrorLogRepository chunkErrorLogRepository;

        @Override
        public void beforeChunk(ChunkContext context) {
            log.debug("[Chunk 시작] step={}, chunkCount={}",
                    context.getStepContext().getStepName(),
                    context.getStepContext().getStepExecution().getCommitCount() + 1);
        }

        @Override
        public void afterChunk(ChunkContext context) {
            log.debug("[Chunk 커밋] step={}, totalWrite={}",
                    context.getStepContext().getStepName(),
                    context.getStepContext().getStepExecution().getWriteCount());
        }

        /**
         * 청크 롤백 발생 시 호출
         * → 롤백된 청크 정보를 ChunkErrorLog에 기록 (DLQ 역할)
         * → 이 청크의 데이터는 처리되지 않았음을 추적
         */
        @Override
        @Transactional(propagation = Propagation.REQUIRES_NEW)
        public void afterChunkError(ChunkContext context) {
            StepExecution stepExecution = context.getStepContext().getStepExecution();
            Exception lastException = (Exception) context.getAttribute(ChunkListener.ROLLBACK_EXCEPTION_KEY);

            log.error("[Chunk 롤백] step={}, rollbackCount={}, cause={}",
                    stepExecution.getStepName(),
                    stepExecution.getRollbackCount(),
                    lastException != null ? lastException.getMessage() : "unknown");

            // 롤백 청크 오류 기록
            ChunkErrorLog errorLog = ChunkErrorLog.builder()
                    .jobExecutionId(stepExecution.getJobExecutionId())
                    .stepName(stepExecution.getStepName())
                    .sku("CHUNK_ROLLBACK")
                    .rawData(String.format("rollbackCount=%d, readCount=%d",
                            stepExecution.getRollbackCount(), stepExecution.getReadCount()))
                    .errorType(lastException != null ? lastException.getClass().getSimpleName() : "Unknown")
                    .errorMessage(lastException != null ? lastException.getMessage() : "Chunk rollback without exception info")
                    .handling(ChunkErrorLog.ErrorHandling.ROLLBACK)
                    .build();
            chunkErrorLogRepository.save(errorLog);
        }
    }

    // ─────────────────────────────────────────────────────────
    // Skip 리스너 - 스킵된 항목을 ChunkErrorLog에 기록
    // ─────────────────────────────────────────────────────────
    @Component
    @RequiredArgsConstructor
    public static class SkipRecordListener implements SkipListener<StockImportItemDto, Object> {

        private final ChunkErrorLogRepository chunkErrorLogRepository;

        private StepExecution stepExecution;

        @BeforeStep
        public void saveStepExecution(StepExecution stepExecution) {
            this.stepExecution = stepExecution;
        }

        private Long currentJobExecutionId() {
            return stepExecution != null ? stepExecution.getJobExecutionId() : null;
        }

        /** Reader 단계 스킵 */
        @Override
        public void onSkipInRead(Throwable t) {
            log.warn("[Skip - Read] 오류: {}", t.getMessage());
            saveSkipLog(currentJobExecutionId(), null, null, t, ChunkErrorLog.ErrorHandling.SKIPPED);
        }

        /** Processor 단계 스킵 */
        @Override
        public void onSkipInProcess(StockImportItemDto item, Throwable t) {
            log.warn("[Skip - Process] SKU={}, qty={}, 오류={}",
                    item.getSku(), item.getQuantity(), t.getMessage());
            String rawData = String.format("sku=%s,type=%s,qty=%s,reason=%s",
                    item.getSku(), item.getTransactionType(), item.getQuantity(), item.getReason());
            saveSkipLog(currentJobExecutionId(), item.getSku(), rawData, t, ChunkErrorLog.ErrorHandling.SKIPPED);
        }

        /** Writer 단계 스킵 */
        @Override
        public void onSkipInWrite(Object item, Throwable t) {
            log.warn("[Skip - Write] item={}, 오류={}", item, t.getMessage());
            saveSkipLog(currentJobExecutionId(), null, item.toString(), t, ChunkErrorLog.ErrorHandling.SKIPPED);
        }

        private void saveSkipLog(Long executionId, String sku, String rawData,
                                 Throwable t, ChunkErrorLog.ErrorHandling handling) {
            try {
                ChunkErrorLog log = ChunkErrorLog.builder()
                        .jobExecutionId(executionId)
                        .stepName("stockImportStep")
                        .sku(sku)
                        .rawData(rawData)
                        .errorType(t.getClass().getSimpleName())
                        .errorMessage(t.getMessage())
                        .handling(handling)
                        .build();
                chunkErrorLogRepository.save(log);
            } catch (Exception e) {
                // 오류 로그 저장 실패는 배치 실패로 이어지면 안 됨
                BatchItemListeners.log.error("[Skip 로그 저장 실패] {}", e.getMessage());
            }
        }
    }

    // ─────────────────────────────────────────────────────────
    // Retry 리스너 - 재시도 이벤트 추적
    // ─────────────────────────────────────────────────────────
    @Component
    public static class RetryEventListener implements RetryListener {

        @Override
        public <T, E extends Throwable> void onError(
                org.springframework.retry.RetryContext context,
                org.springframework.retry.RetryCallback<T, E> callback,
                Throwable throwable) {
            log.warn("[Retry] 재시도 {}회차 실패: exception={}, message={}",
                    context.getRetryCount(), throwable.getClass().getSimpleName(), throwable.getMessage());
        }

        @Override
        public <T, E extends Throwable> boolean open(
                org.springframework.retry.RetryContext context,
                org.springframework.retry.RetryCallback<T, E> callback) {
            return true; // 재시도 허용
        }

        @Override
        public <T, E extends Throwable> void close(
                org.springframework.retry.RetryContext context,
                org.springframework.retry.RetryCallback<T, E> callback,
                Throwable throwable) {
            if (throwable != null && context.getRetryCount() > 0) {
                if (context.isExhaustedOnly()) {
                    log.error("[Retry 소진] 최대 재시도 초과: retryCount={}, exception={}",
                            context.getRetryCount(), throwable.getClass().getSimpleName());
                } else {
                    log.info("[Retry 성공] {}회 재시도 후 성공", context.getRetryCount());
                }
            }
        }
    }
}
