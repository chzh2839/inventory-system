package com.inventory.benchmark;

import com.inventory.domain.entity.Product;
import com.inventory.domain.enums.TransactionType;
import com.inventory.domain.repository.ProductRepository;
import com.inventory.dto.request.StockRequest;
import com.inventory.service.InventoryService;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 락 전략 3종 성능 벤치마크
 *
 * 실행 조건: Redis localhost:6379 실행 중
 * 실행 명령: ./gradlew benchmark
 *
 * 측정 지표: 처리량(ops/sec), 평균·P95·P99 지연시간, 에러율
 * 동시성 수준: 10 / 50 / 100 스레드
 */
@Tag("benchmark")
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@ActiveProfiles("benchmark")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@DisplayName("Lock Strategy Performance Benchmark")
class LockPerformanceBenchmarkTest {

    // ─── 벤치마크 상수 ───────────────────────────────────────────
    private static final int[] THREAD_COUNTS  = {10, 50, 100};
    private static final int   OPS_PER_THREAD = 10;
    private static final int   WARMUP_THREADS = 5;
    private static final int   WARMUP_OPS     = 5;
    private static final int   STOCK_BUFFER   = 500;

    private static final List<BenchmarkResult> ALL_RESULTS = new CopyOnWriteArrayList<>();

    @Autowired private InventoryService inventoryService;
    @Autowired private ProductRepository productRepository;
    @Autowired private PlatformTransactionManager txManager;

    // ─── 테스트 메서드 ───────────────────────────────────────────

    @Test
    @Order(1)
    @DisplayName("[1] 비관적 락 – stockOut() SELECT FOR UPDATE")
    void benchmarkPessimisticLock() throws InterruptedException {
        System.out.println("\n>>> [1/3] 비관적 락 벤치마크 시작...");

        for (int threads : THREAD_COUNTS) {
            int initialStock = threads * OPS_PER_THREAD + STOCK_BUFFER;

            Product warmupProd = createProduct("BENCH-PESS-WU-" + threads, initialStock);
            runWarmup(warmupProd.getId(), threads,
                id -> inventoryService.stockOut(stockOutReq(id, 1), "warmup"));

            Product measProd = createProduct("BENCH-PESS-" + threads, initialStock);
            BenchmarkResult result = runMeasurement(
                "Pessimistic", threads, OPS_PER_THREAD, measProd.getId(),
                id -> inventoryService.stockOut(stockOutReq(id, 1), "bench"));
            ALL_RESULTS.add(result);

            System.out.printf("  threads=%3d → %,.0f ops/sec, avg=%.1fms, p99=%.1fms, errors=%d%n",
                threads, result.throughputOps(), result.avgMs(), result.p99Ms(), result.errorCount());
        }
    }

    @Test
    @Order(2)
    @DisplayName("[2] 낙관적 락 – stockIn() @Version + @Retryable")
    void benchmarkOptimisticLock() throws InterruptedException {
        System.out.println("\n>>> [2/3] 낙관적 락 벤치마크 시작...");

        for (int threads : THREAD_COUNTS) {
            Product warmupProd = createProduct("BENCH-OPT-WU-" + threads, 0);
            runWarmup(warmupProd.getId(), threads,
                id -> inventoryService.stockIn(stockInReq(id, 1), "warmup"));

            Product measProd = createProduct("BENCH-OPT-" + threads, 0);
            BenchmarkResult result = runMeasurement(
                "Optimistic", threads, OPS_PER_THREAD, measProd.getId(),
                id -> inventoryService.stockIn(stockInReq(id, 1), "bench"));
            ALL_RESULTS.add(result);

            System.out.printf("  threads=%3d → %,.0f ops/sec, avg=%.1fms, p99=%.1fms, errors=%d%n",
                threads, result.throughputOps(), result.avgMs(), result.p99Ms(), result.errorCount());
        }
    }

    @Test
    @Order(3)
    @DisplayName("[3] 분산 락 – distributedStockOut() Redisson RLock")
    void benchmarkDistributedLock() throws InterruptedException {
        System.out.println("\n>>> [3/3] 분산 락 벤치마크 시작...");

        for (int threads : THREAD_COUNTS) {
            int initialStock = threads * OPS_PER_THREAD + STOCK_BUFFER;

            Product warmupProd = createProduct("BENCH-DIST-WU-" + threads, initialStock);
            runWarmup(warmupProd.getId(), threads,
                id -> inventoryService.distributedStockOut(stockOutReq(id, 1), "warmup"));

            Product measProd = createProduct("BENCH-DIST-" + threads, initialStock);
            BenchmarkResult result = runMeasurement(
                "Distributed", threads, OPS_PER_THREAD, measProd.getId(),
                id -> inventoryService.distributedStockOut(stockOutReq(id, 1), "bench"));
            ALL_RESULTS.add(result);

            System.out.printf("  threads=%3d → %,.0f ops/sec, avg=%.1fms, p99=%.1fms, errors=%d%n",
                threads, result.throughputOps(), result.avgMs(), result.p99Ms(), result.errorCount());
        }
    }

    @AfterAll
    static void printComparisonTable() {
        System.out.println(formatTable(ALL_RESULTS));
    }

    // ─── 측정 엔진 ───────────────────────────────────────────────

    @FunctionalInterface
    interface BenchmarkOperation {
        void execute(Long productId) throws Exception;
    }

    private BenchmarkResult runMeasurement(
            String lockType, int threadCount, int opsPerThread,
            Long productId, BenchmarkOperation op) throws InterruptedException {

        int totalOps          = threadCount * opsPerThread;
        long[] latenciesNs    = new long[totalOps];
        AtomicInteger slot    = new AtomicInteger();
        AtomicInteger success = new AtomicInteger();
        AtomicInteger errors  = new AtomicInteger();

        ExecutorService pool  = Executors.newFixedThreadPool(threadCount);
        CountDownLatch start  = new CountDownLatch(1);
        CountDownLatch done   = new CountDownLatch(threadCount);

        for (int t = 0; t < threadCount; t++) {
            pool.submit(() -> {
                try {
                    start.await();
                    for (int i = 0; i < opsPerThread; i++) {
                        long t0 = System.nanoTime();
                        try {
                            op.execute(productId);
                            success.incrementAndGet();
                        } catch (Exception e) {
                            errors.incrementAndGet();
                        } finally {
                            int s = slot.getAndIncrement();
                            if (s < totalOps) latenciesNs[s] = System.nanoTime() - t0;
                        }
                    }
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                } finally {
                    done.countDown();
                }
            });
        }

        long wallStart = System.nanoTime();
        start.countDown();
        boolean completed = done.await(10, TimeUnit.MINUTES);
        long wallMs = (System.nanoTime() - wallStart) / 1_000_000L;
        pool.shutdownNow();

        if (!completed) {
            System.err.printf("WARNING: 10분 타임아웃 (lockType=%s, threads=%d)%n", lockType, threadCount);
        }

        int actual = Math.min(slot.get(), totalOps);
        Arrays.sort(latenciesNs, 0, actual);

        return new BenchmarkResult(
            lockType, threadCount, totalOps,
            success.get(), errors.get(),
            actual > 0 && wallMs > 0 ? actual * 1000.0 / wallMs : 0,
            avg(latenciesNs, actual),
            percentile(latenciesNs, actual, 95),
            percentile(latenciesNs, actual, 99),
            wallMs
        );
    }

    private void runWarmup(Long productId, int threads, BenchmarkOperation op)
            throws InterruptedException {
        int wt = Math.min(threads, WARMUP_THREADS);
        ExecutorService pool = Executors.newFixedThreadPool(wt);
        CountDownLatch done  = new CountDownLatch(wt);
        for (int t = 0; t < wt; t++) {
            pool.submit(() -> {
                try {
                    for (int i = 0; i < WARMUP_OPS; i++) {
                        try { op.execute(productId); } catch (Exception ignored) {}
                    }
                } finally {
                    done.countDown();
                }
            });
        }
        done.await(2, TimeUnit.MINUTES);
        pool.shutdownNow();
        Thread.sleep(200);
    }

    // ─── 헬퍼 메서드 ─────────────────────────────────────────────

    private Product createProduct(String sku, int stock) {
        return new TransactionTemplate(txManager).execute(status ->
            productRepository.save(Product.builder()
                .sku(sku)
                .name("Benchmark Product")
                .category("BENCH")
                .price(BigDecimal.valueOf(100))
                .stockQuantity(stock)
                .safetyStock(0)
                .build())
        );
    }

    private StockRequest.Adjust stockOutReq(Long id, int qty) {
        return StockRequest.Adjust.builder()
            .productId(id).quantity(qty)
            .type(TransactionType.STOCK_OUT).reason("bench")
            .build();
    }

    private StockRequest.Adjust stockInReq(Long id, int qty) {
        return StockRequest.Adjust.builder()
            .productId(id).quantity(qty)
            .type(TransactionType.STOCK_IN).reason("bench")
            .build();
    }

    // ─── 통계 계산 ───────────────────────────────────────────────

    private static double avg(long[] ns, int n) {
        if (n == 0) return 0.0;
        long sum = 0;
        for (int i = 0; i < n; i++) sum += ns[i];
        return sum / (double) n / 1_000_000.0;
    }

    private static double percentile(long[] sortedNs, int n, double p) {
        if (n == 0) return 0.0;
        int idx = (int) Math.ceil(p / 100.0 * n) - 1;
        return sortedNs[Math.max(0, Math.min(idx, n - 1))] / 1_000_000.0;
    }

    // ─── 결과 타입 ───────────────────────────────────────────────

    record BenchmarkResult(
        String lockType,
        int concurrency,
        int totalScheduled,
        int successCount,
        int errorCount,
        double throughputOps,
        double avgMs,
        double p95Ms,
        double p99Ms,
        long durationMs
    ) {
        double errorRatePct() {
            return totalScheduled > 0 ? errorCount * 100.0 / totalScheduled : 0.0;
        }
    }

    // ─── 출력 테이블 ─────────────────────────────────────────────

    private static String formatTable(List<BenchmarkResult> results) {
        String SEP  = "=".repeat(88);
        String DSEP = "-".repeat(88);

        StringBuilder sb = new StringBuilder();
        sb.append("\n").append(SEP).append("\n");
        sb.append("              INVENTORY LOCK STRATEGY — PERFORMANCE COMPARISON\n");
        sb.append(SEP).append("\n");
        sb.append(String.format("%-14s | %7s | %10s | %9s | %9s | %9s | %8s%n",
            "Strategy", "Threads", "Ops/sec", "Avg(ms)", "P95(ms)", "P99(ms)", "ErrRate"));
        sb.append(DSEP).append("\n");

        String lastType = null;
        for (BenchmarkResult r : results) {
            if (lastType != null && !r.lockType().equals(lastType)) {
                sb.append(DSEP).append("\n");
            }
            sb.append(String.format("%-14s | %7d | %10.1f | %9.2f | %9.2f | %9.2f | %7.1f%%%n",
                r.lockType(), r.concurrency(), r.throughputOps(),
                r.avgMs(), r.p95Ms(), r.p99Ms(), r.errorRatePct()));
            lastType = r.lockType();
        }

        sb.append(SEP).append("\n");
        sb.append("Pessimistic  → stockOut()             SELECT FOR UPDATE; 재고 차감\n");
        sb.append("Optimistic   → stockIn()              @Version+@Retryable(max=3); 재고 증가\n");
        sb.append("Distributed  → distributedStockOut()  Redisson RLock (Pub/Sub); 재고 차감\n");
        sb.append("ErrRate: 비관적=락 타임아웃, 낙관적=재시도 소진(3회), 분산=락 타임아웃\n");
        sb.append("주의: H2 인메모리 DB 환경 (실제 MySQL 수치와 다를 수 있음)\n");
        sb.append(SEP).append("\n");
        return sb.toString();
    }
}
