package com.inventory.controller;

import com.inventory.domain.entity.ChunkErrorLog;
import com.inventory.dto.request.StockRequest;
import com.inventory.dto.response.ApiResponse;
import com.inventory.service.batch.BatchJobService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;

@Tag(name = "Batch", description = "대용량 배치 처리 API [ADMIN 전용]")
@SecurityRequirement(name = "bearerAuth")
@RestController
@RequestMapping("/api/batch")
@RequiredArgsConstructor
public class BatchController {

    private final BatchJobService batchJobService;

    @Operation(summary = "CSV 파일 기반 대량 재고 처리 [Spring Batch Chunk]",
               description = "비동기 실행. Retry(인프라 오류) / Skip(데이터 오류) / Rollback(재고 부족) 자동 적용.")
    @PostMapping("/stock-import")
    public ApiResponse<Map<String, Object>> launchStockImport(
            @RequestBody StockRequest.BulkAdjust request) throws Exception {
        Long jobId = batchJobService.launchStockImportJob(request.getCsvFilePath(), request.getChunkSize());
        return ApiResponse.ok("배치 Job 시작됨", Map.of("jobId", jobId));
    }

    @Operation(summary = "실패한 Job 재시작",
               description = """
                   FAILED 또는 STOPPED 상태의 Job을 마지막 커밋 청크 이후부터 재개.
                   Reader의 saveState=true 덕분에 이미 처리된 청크는 재처리하지 않음.
                   """)
    @PostMapping("/restart/{executionId}")
    public ApiResponse<Map<String, Object>> restartJob(@PathVariable Long executionId) throws Exception {
        Long newExecutionId = batchJobService.restartFailedJob(executionId);
        return ApiResponse.ok("Job 재시작됨", Map.of(
                "previousExecutionId", executionId,
                "newExecutionId", newExecutionId
        ));
    }

    @Operation(summary = "배치 Job 실행 상태 조회 (스킵/롤백/재시작 가능 여부 포함)")
    @GetMapping("/status/{jobId}")
    public ApiResponse<Map<String, Object>> getJobStatus(@PathVariable Long jobId) {
        return ApiResponse.ok(batchJobService.getJobStatus(jobId));
    }

    @Operation(summary = "실패한 Job 목록 조회",
               description = "재시작 대상 확인용. springBatchExecutionId로 /restart 호출 가능.")
    @GetMapping("/failed")
    public ApiResponse<List<Map<String, Object>>> getFailedJobs() {
        return ApiResponse.ok(batchJobService.getFailedJobs());
    }

    @Operation(summary = "특정 Job의 청크 오류 기록 조회 (DLQ)",
               description = "스킵된 데이터, 롤백된 청크 상세 내역. 수동 재처리 시 활용.")
    @GetMapping("/errors/{executionId}")
    public ApiResponse<List<ChunkErrorLog>> getChunkErrors(@PathVariable Long executionId) {
        return ApiResponse.ok(batchJobService.getChunkErrors(executionId));
    }

    @Operation(summary = "미해결 오류 전체 조회",
               description = "resolved=false 인 모든 청크 오류 기록. 운영 대시보드용.")
    @GetMapping("/errors/unresolved")
    public ApiResponse<List<ChunkErrorLog>> getUnresolvedErrors() {
        return ApiResponse.ok(batchJobService.getUnresolvedErrors());
    }

    @Operation(summary = "오류 레코드 수동 처리 완료 처리",
               description = "오류 확인 및 수동 재처리 후 resolved=true 로 마킹.")
    @PatchMapping("/errors/{errorLogId}/resolve")
    public ApiResponse<Void> resolveError(
            @PathVariable Long errorLogId,
            @RequestParam String note) {
        batchJobService.resolveErrorLog(errorLogId, note);
        return ApiResponse.ok(null);
    }

    @Operation(summary = "이력 데이터 아카이브 [JDBC Batch + 청크별 롤백]",
               description = "실패한 청크만 건너뛰고 다음 청크 계속 처리. 실패 청크는 ChunkErrorLog 기록.")
    @PostMapping("/archive")
    public ApiResponse<Map<String, Object>> archiveTransactions(
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) LocalDateTime before,
            @RequestParam(defaultValue = "1000") int chunkSize) {
        return ApiResponse.ok(batchJobService.archiveOldTransactions(before, chunkSize));
    }
}
