package com.inventory.service.batch;

import com.inventory.domain.entity.Product;
import com.inventory.domain.entity.StockTransaction;
import com.inventory.domain.enums.TransactionType;
import com.inventory.domain.repository.BatchJobStatusRepository;
import com.inventory.domain.repository.ChunkErrorLogRepository;
import com.inventory.domain.repository.ProductRepository;
import com.inventory.exception.InsufficientStockException;
import com.inventory.service.batch.BatchItemListeners.*;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.batch.core.*;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.launch.JobLauncher;
import org.springframework.batch.core.launch.support.TaskExecutorJobLauncher;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.item.*;
import org.springframework.batch.item.database.JdbcBatchItemWriter;
import org.springframework.batch.item.database.builder.JdbcBatchItemWriterBuilder;
import org.springframework.batch.item.file.FlatFileItemReader;
import org.springframework.batch.item.file.builder.FlatFileItemReaderBuilder;
import org.springframework.batch.item.file.mapping.BeanWrapperFieldSetMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.FileSystemResource;
import org.springframework.core.task.SimpleAsyncTaskExecutor;
import org.springframework.retry.RetryListener;
import org.springframework.retry.backoff.ExponentialBackOffPolicy;
import org.springframework.transaction.PlatformTransactionManager;

import org.springframework.jdbc.core.namedparam.MapSqlParameterSource;

import javax.sql.DataSource;
import java.util.List;

/**
 * Spring Batch + JDBC Batch 혼합 대용량 처리 설정
 *
 * ┌──────────────────────────────────────────────────────────────────────────┐
 * │  오류 처리 3계층 전략                                                      │
 * │                                                                           │
 * │  1. [Retry] 일시적 인프라 오류 → 자동 재시도 (최대 3회, 지수 백오프)        │
 * │     DB 연결 끊김, 쿼리 타임아웃 등 잠시 후 재시도 시 성공 가능한 오류       │
 * │     재시도 간격: 1초 → 2초 → 4초 (exponential backoff)                   │
 * │                                                                           │
 * │  2. [Skip] 데이터 오류 → 해당 아이템 스킵 + ChunkErrorLog 기록            │
 * │     존재하지 않는 SKU, 음수 수량 등 재시도해도 동일하게 실패하는 오류       │
 * │     skipLimit(100건) 초과 시 Job 전체 실패로 전환                         │
 * │                                                                           │
 * │  3. [Rollback] 비즈니스 위반 오류 → 청크 단위 롤백 + Job 실패             │
 * │     재고 부족(InsufficientStockException) 등 운영자 개입이 필요한 오류    │
 * │     해당 청크(1000건)만 롤백, 이전 커밋된 청크는 유지                      │
 * │                                                                           │
 * │  오류 기록:                                                                │
 * │    Skip/Rollback 발생 → ChunkErrorLog (DLQ) 저장                        │
 * │    Job 완료/실패 → BatchJobStatus 업데이트                                │
 * │                                                                           │
 * │  재시작 (Restart):                                                        │
 * │    실패한 Job의 동일 파라미터로 재실행 시 Spring Batch가                   │
 * │    마지막으로 커밋된 청크 이후부터 자동 재개 (처음부터 재처리 X)           │
 * └──────────────────────────────────────────────────────────────────────────┘
 */
@Slf4j
@Configuration
@RequiredArgsConstructor
public class StockBatchConfig {

    private final JobRepository jobRepository;
    private final PlatformTransactionManager transactionManager;
    private final DataSource dataSource;
    private final ProductRepository productRepository;

    // 리스너 주입
    private final JobStatusListener jobStatusListener;
    private final StepProgressListener stepProgressListener;
    private final ChunkRollbackListener chunkRollbackListener;
    private final SkipRecordListener skipRecordListener;
    private final RetryEventListener retryEventListener;

    static final int CHUNK_SIZE  = 1000;
    static final int SKIP_LIMIT  = 100;   // 이 수 이상 스킵되면 Job 실패로 전환
    static final int RETRY_LIMIT = 3;     // 최대 재시도 횟수

    // ─────────────────────────────────────────────────
    // Job 정의
    // ─────────────────────────────────────────────────
    @Bean
    public Job stockBulkImportJob() {
        return new JobBuilder("stockBulkImportJob", jobRepository)
                .start(stockImportStep())
                .next(lowStockAlertStep())
                .listener(jobStatusListener)   // Job 시작/완료 이력 기록
                .build();
    }

    // ─────────────────────────────────────────────────
    // Step 1: CSV → DB Bulk Insert
    //
    // .faultTolerant() 활성화로 Retry / Skip / Rollback 정책 적용
    // ─────────────────────────────────────────────────
    @Bean
    public Step stockImportStep() {
        return new StepBuilder("stockImportStep", jobRepository)
                .<StockImportItemDto, StockTransaction>chunk(CHUNK_SIZE, transactionManager)
                .reader(stockCsvReader(null))
                .processor(stockItemProcessor())
                .writer(stockTransactionJdbcWriter())

                // ── 오류 허용 모드 활성화 ──────────────────────────────────
                .faultTolerant()

                // ── [Retry 정책] 일시적 인프라 오류 자동 재시도 ────────────
                // transientDataAccessException: DB 연결 일시 단절
                // queryTimeoutException: 쿼리 타임아웃
                // 재시도 불가: IllegalArgumentException, InsufficientStockException
                .retryPolicy(BatchRetryPolicy.createRetryPolicy())
                .retryLimit(RETRY_LIMIT)

                // ── [Skip 정책] 데이터 오류 스킵 ───────────────────────────
                // IllegalArgumentException: 존재하지 않는 SKU, 음수 수량 등
                // skipLimit 초과 시 Job 실패 전환
                .skipPolicy(BatchRetryPolicy.createSkipPolicy(SKIP_LIMIT))

                // ── [Rollback 제어] 스킵된 예외는 롤백 유발 안 함 ──────────
                // 기본적으로 예외 발생 시 청크 롤백 → 스킵 예외는 제외
                .noRollback(IllegalArgumentException.class)

                // ── 리스너 등록 ────────────────────────────────────────────
                .listener((StepExecutionListener) stepProgressListener)
                .listener((ChunkListener) chunkRollbackListener)    // 청크 롤백 기록
                .listener((SkipListener<StockImportItemDto, Object>) skipRecordListener) // 스킵 기록
                .listener((RetryListener) retryEventListener)        // 재시도 추적

                .build();
    }

    // ─────────────────────────────────────────────────
    // Step 2: 안전재고 미만 상품 알림 처리
    // ─────────────────────────────────────────────────
    @Bean
    public Step lowStockAlertStep() {
        return new StepBuilder("lowStockAlertStep", jobRepository)
                .<Product, Product>chunk(500, transactionManager)
                .reader(lowStockProductReader())
                .processor(item -> {
                    log.warn("[안전재고 경고] SKU={}, 현재재고={}, 안전재고={}",
                            item.getSku(), item.getStockQuantity(), item.getSafetyStock());
                    return item;
                })
                .writer(items -> log.info("[안전재고] {}개 상품 알림 처리 완료", items.size()))
                .faultTolerant()
                .skip(Exception.class)   // 알림 실패는 스킵 (메인 처리가 더 중요)
                .skipLimit(Integer.MAX_VALUE)
                .listener((StepExecutionListener) stepProgressListener)
                .build();
    }

    // ─────────────────────────────────────────────────
    // Reader: CSV 파일 읽기
    // @StepScope: Job 파라미터 런타임 주입 (지연 바인딩)
    // ─────────────────────────────────────────────────
    @Bean
    @StepScope
    public FlatFileItemReader<StockImportItemDto> stockCsvReader(
            @Value("#{jobParameters['filePath']}") String filePath) {

        return new FlatFileItemReaderBuilder<StockImportItemDto>()
                .name("stockCsvReader")
                .resource(new FileSystemResource(filePath != null ? filePath : "/tmp/stock_import.csv"))
                .delimited()
                .names("sku", "transactionType", "quantity", "reason")
                .fieldSetMapper(new BeanWrapperFieldSetMapper<>() {{
                    setTargetType(StockImportItemDto.class);
                }})
                .linesToSkip(1)  // 헤더 스킵
                .saveState(true) // ★ 재시작 포인트 저장 (실패 후 재시작 시 마지막 읽은 줄부터 재개)
                .build();
    }

    // ─────────────────────────────────────────────────
    // Processor: 비즈니스 로직 적용
    //
    // 예외 유형에 따라 처리 방향이 달라짐:
    //   IllegalArgumentException → skip (데이터 오류)
    //   InsufficientStockException → 롤백 + Job 실패 (비즈니스 위반)
    //   TransientDataAccessException → retry (인프라 오류)
    // ─────────────────────────────────────────────────
    @Bean
    public ItemProcessor<StockImportItemDto, StockTransaction> stockItemProcessor() {
        return item -> {
            // 유효성 검사 → IllegalArgumentException → skip 처리됨
            if (item.getSku() == null || item.getSku().isBlank()) {
                throw new IllegalArgumentException("SKU 누락: " + item);
            }
            if (item.getQuantity() == null || item.getQuantity() <= 0) {
                throw new IllegalArgumentException("수량 오류: sku=" + item.getSku() + ", qty=" + item.getQuantity());
            }
            if (item.getTransactionType() == null || item.getTransactionType().isBlank()) {
                throw new IllegalArgumentException("트랜잭션 타입 누락: sku=" + item.getSku());
            }

            Product product = productRepository.findBySku(item.getSku()).orElse(null);
            if (product == null) {
                // SKU 없음 → skip
                throw new IllegalArgumentException("존재하지 않는 SKU: " + item.getSku());
            }

            TransactionType type;
            try {
                type = TransactionType.valueOf(item.getTransactionType());
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("지원하지 않는 트랜잭션 타입: " + item.getTransactionType());
            }

            int stockBefore = product.getStockQuantity();

            switch (type) {
                case STOCK_IN -> product.increaseStock(item.getQuantity());
                case STOCK_OUT -> {
                    // 재고 부족 → InsufficientStockException → noRollback 대상 아님 → 청크 롤백
                    if (product.getStockQuantity() < item.getQuantity()) {
                        throw new InsufficientStockException(
                                product.getSku(), product.getStockQuantity(), item.getQuantity());
                    }
                    product.decreaseStock(item.getQuantity());
                }
                default -> throw new IllegalArgumentException("배치에서 지원하지 않는 타입: " + type);
            }

            return StockTransaction.builder()
                    .product(product)
                    .transactionType(type)
                    .quantity(item.getQuantity())
                    .stockBefore(stockBefore)
                    .stockAfter(product.getStockQuantity())
                    .reason(item.getReason())
                    .processedBy("BATCH_JOB")
                    .build();
        };
    }

    // ─────────────────────────────────────────────────
    // Writer: JDBC Batch Insert
    // ─────────────────────────────────────────────────
    @Bean
    public JdbcBatchItemWriter<StockTransaction> stockTransactionJdbcWriter() {
        return new JdbcBatchItemWriterBuilder<StockTransaction>()
                .dataSource(dataSource)
                .sql("INSERT INTO stock_transactions " +
                     "(product_id, transaction_type, quantity, stock_before, stock_after, reason, processed_by, created_at) " +
                     "VALUES (:productId, :transactionType, :quantity, :stockBefore, :stockAfter, :reason, :processedBy, NOW())")
                .itemSqlParameterSourceProvider(item -> {
                    MapSqlParameterSource params = new MapSqlParameterSource();
                    params.addValue("productId", item.getProduct().getId());
                    params.addValue("transactionType", item.getTransactionType().name());
                    params.addValue("quantity", item.getQuantity());
                    params.addValue("stockBefore", item.getStockBefore());
                    params.addValue("stockAfter", item.getStockAfter());
                    params.addValue("reason", item.getReason());
                    params.addValue("processedBy", item.getProcessedBy());
                    return params;
                })
                .build();
    }

    // ─────────────────────────────────────────────────
    // 안전재고 미만 상품 Reader
    // ─────────────────────────────────────────────────
    @Bean
    public ItemReader<Product> lowStockProductReader() {
        List<Product> lowStockProducts = productRepository.findLowStockProducts();
        return new ItemReader<>() {
            private int index = 0;
            @Override
            public Product read() {
                return index < lowStockProducts.size() ? lowStockProducts.get(index++) : null;
            }
        };
    }

    // ─────────────────────────────────────────────────
    // 비동기 Job Launcher (API 호출 즉시 반환)
    // ─────────────────────────────────────────────────
    @Bean(name = "asyncJobLauncher")
    public JobLauncher asyncJobLauncher() throws Exception {
        TaskExecutorJobLauncher launcher = new TaskExecutorJobLauncher();
        launcher.setJobRepository(jobRepository);
        launcher.setTaskExecutor(new SimpleAsyncTaskExecutor());
        launcher.afterPropertiesSet();
        return launcher;
    }
}
