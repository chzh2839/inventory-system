package com.inventory;

import com.inventory.domain.entity.ChunkErrorLog;
import com.inventory.domain.entity.Product;
import com.inventory.domain.repository.ChunkErrorLogRepository;
import com.inventory.domain.repository.ProductRepository;
import com.inventory.service.batch.BatchJobService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.redisson.api.RedissonClient;
import org.springframework.batch.core.BatchStatus;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.explore.JobExplorer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.test.context.ActiveProfiles;

import java.io.FileWriter;
import java.io.PrintWriter;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 배치 오류 처리 통합 테스트
 *
 * 시나리오 1: 정상 데이터 100% → 전부 처리
 * 시나리오 2: 일부 무효 SKU 포함 → 해당 아이템 Skip, 나머지 처리 계속
 * 시나리오 3: 재고 부족 데이터 포함 → 청크 롤백 + Job 실패 → 재시작
 */
@SpringBootTest
@ActiveProfiles("test")
class BatchErrorHandlingTest {

    @MockBean
    @SuppressWarnings("unused")
    private RedissonClient redissonClient;

    @Autowired BatchJobService batchJobService;
    @Autowired ProductRepository productRepository;
    @Autowired ChunkErrorLogRepository chunkErrorLogRepository;
    @Autowired JobExplorer jobExplorer;

    @BeforeEach
    void setUp() {
        // 테스트용 상품 등록
        saveProduct("SKU-A", 100);
        saveProduct("SKU-B", 50);
        saveProduct("SKU-C", 200);
    }

    @Test
    @DisplayName("정상 CSV → 모두 처리, Skip/Rollback 없음")
    void allValid_noErrors() throws Exception {
        Path csv = createCsv(
                "sku,transactionType,quantity,reason",
                "SKU-A,STOCK_IN,10,입고",
                "SKU-B,STOCK_IN,5,입고",
                "SKU-C,STOCK_IN,20,입고"
        );

        Long jobId = batchJobService.launchStockImportJob(csv.toString(), 1000);
        awaitJob(jobId);

        Map<String, Object> status = batchJobService.getJobStatus(jobId);
        assertThat(status.get("status")).isEqualTo("COMPLETED");
        assertThat((Long) status.get("totalWrite")).isEqualTo(3L);
        assertThat((Long) status.get("totalSkip")).isEqualTo(0L);

        Files.deleteIfExists(csv);
    }

    @Test
    @DisplayName("존재하지 않는 SKU 포함 → Skip 처리, 나머지는 정상 완료")
    void invalidSku_skipped_othersProcessed() throws Exception {
        Path csv = createCsv(
                "sku,transactionType,quantity,reason",
                "SKU-A,STOCK_IN,10,입고",
                "NOT-EXIST,STOCK_IN,5,없는SKU",   // ← Skip 대상
                "SKU-C,STOCK_IN,20,입고"
        );

        Long jobId = batchJobService.launchStockImportJob(csv.toString(), 1000);
        awaitJob(jobId);

        Map<String, Object> status = batchJobService.getJobStatus(jobId);
        // 스킵 있어도 Job은 COMPLETED (skipLimit 미초과)
        assertThat(status.get("status")).isEqualTo("COMPLETED");
        assertThat((Long) status.get("totalWrite")).isEqualTo(2L);
        assertThat((Long) status.get("totalSkip")).isEqualTo(1L);

        // ChunkErrorLog에 스킵된 항목 기록되어야 함
        List<ChunkErrorLog> errors = batchJobService.getChunkErrors(jobId);
        assertThat(errors).isNotEmpty();
        assertThat(errors.get(0).getHandling()).isEqualTo(ChunkErrorLog.ErrorHandling.SKIPPED);

        Files.deleteIfExists(csv);
    }

    @Test
    @DisplayName("재고 부족 포함 → 청크 롤백 + Job FAILED → 재시작 가능 상태 반환")
    void insufficientStock_rollbackAndRestartable() throws Exception {
        Path csv = createCsv(
                "sku,transactionType,quantity,reason",
                "SKU-A,STOCK_IN,10,입고",
                "SKU-B,STOCK_OUT,9999,재고부족유발"  // ← 재고 50개인데 9999 출고
        );

        Long jobId = batchJobService.launchStockImportJob(csv.toString(), 1000);
        awaitJob(jobId);

        Map<String, Object> status = batchJobService.getJobStatus(jobId);
        // 재고 부족은 Skip 불가 → 청크 롤백 → Job FAILED
        assertThat(status.get("status")).isEqualTo("FAILED");
        assertThat((Boolean) status.get("restartable")).isTrue();

        // ChunkErrorLog에 롤백 청크 기록 확인
        List<ChunkErrorLog> errors = batchJobService.getChunkErrors(jobId);
        assertThat(errors).isNotEmpty();
        assertThat(errors.stream()
                .anyMatch(e -> e.getHandling() == ChunkErrorLog.ErrorHandling.ROLLBACK))
                .isTrue();

        Files.deleteIfExists(csv);
    }

    // ─────── 헬퍼 ───────

    private void saveProduct(String sku, int stock) {
        if (productRepository.findBySku(sku).isEmpty()) {
            productRepository.save(Product.builder()
                    .sku(sku).name(sku + " 상품").category("TEST")
                    .price(BigDecimal.valueOf(1000))
                    .stockQuantity(stock).safetyStock(5).build());
        }
    }

    private Path createCsv(String... lines) throws Exception {
        Path path = Files.createTempFile("batch-test-", ".csv");
        try (PrintWriter pw = new PrintWriter(new FileWriter(path.toFile()))) {
            for (String line : lines) pw.println(line);
        }
        return path;
    }

    private void awaitJob(Long jobId) throws InterruptedException {
        for (int i = 0; i < 30; i++) {
            JobExecution execution = jobExplorer.getJobExecution(jobId);
            if (execution != null) {
                BatchStatus s = execution.getStatus();
                if (s == BatchStatus.COMPLETED || s == BatchStatus.FAILED || s == BatchStatus.STOPPED) return;
            }
            Thread.sleep(500);
        }
    }
}
