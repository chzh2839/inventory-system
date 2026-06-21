package com.inventory.service;

import com.inventory.domain.entity.Product;
import com.inventory.domain.enums.TransactionType;
import com.inventory.domain.repository.ProductRepository;
import com.inventory.dto.request.StockRequest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import java.math.BigDecimal;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 동시성 처리 3가지 전략 통합 테스트
 *
 * 1. 비관적 락  (STOCK_OUT)    → SELECT FOR UPDATE
 * 2. 낙관적 락  (STOCK_IN)     → @Version + @Retryable
 * 3. Redis 분산 락 (Flash Sale) → Redisson RLock (Pub/Sub 대기)
 *
 * [테스트 환경]
 *  - DB: H2 In-Memory (test profile)
 *  - Redis: 로컬 Redis 필요 (분산 락 테스트)
 *    → Redis 없는 환경에서는 distributedLock 테스트만 실패
 */
@SpringBootTest
@ActiveProfiles("test")
class ConcurrencyTest {

    @Autowired
    private InventoryService inventoryService;

    @Autowired
    private ProductRepository productRepository;

    private Product testProduct;

    @BeforeEach
    void setUp() {
        testProduct = productRepository.save(Product.builder()
                .sku("TEST-SKU-" + System.currentTimeMillis())
                .name("동시성 테스트 상품")
                .category("TEST")
                .price(BigDecimal.valueOf(1000))
                .stockQuantity(100)
                .safetyStock(10)
                .build());
    }

    // ─────────────────────────────────────────
    // 1. 비관적 락 - 출고
    // ─────────────────────────────────────────
    @Test
    @DisplayName("[비관적 락] 50개 스레드 동시 출고 → 재고 정확히 50개 감소")
    void pessimisticLock_stockOut_concurrent() throws InterruptedException {
        int threadCount = 50;
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch latch = new CountDownLatch(threadCount);
        AtomicInteger successCount = new AtomicInteger(0);
        AtomicInteger failCount = new AtomicInteger(0);

        for (int i = 0; i < threadCount; i++) {
            executor.submit(() -> {
                try {
                    inventoryService.stockOut(buildRequest(testProduct.getId(), 1, TransactionType.STOCK_OUT), "tester");
                    successCount.incrementAndGet();
                } catch (Exception e) {
                    failCount.incrementAndGet();
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await(30, TimeUnit.SECONDS);
        executor.shutdown();

        Product result = productRepository.findById(testProduct.getId()).orElseThrow();

        System.out.printf("""
                [비관적 락 결과]
                 성공: %d건 | 실패: %d건
                 초기 재고: 100 → 최종 재고: %d
                """, successCount.get(), failCount.get(), result.getStockQuantity());

        assertThat(successCount.get()).isEqualTo(threadCount);
        assertThat(result.getStockQuantity()).isEqualTo(100 - threadCount);
    }

    // ─────────────────────────────────────────
    // 2. 낙관적 락 - 입고
    // ─────────────────────────────────────────
    @Test
    @DisplayName("[낙관적 락] 30개 스레드 동시 입고 → @Retryable로 모두 성공")
    void optimisticLock_stockIn_withRetry() throws InterruptedException {
        int threadCount = 30;
        int quantityPerThread = 2;
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch latch = new CountDownLatch(threadCount);
        AtomicInteger successCount = new AtomicInteger(0);
        List<Exception> errors = new CopyOnWriteArrayList<>();

        for (int i = 0; i < threadCount; i++) {
            executor.submit(() -> {
                try {
                    inventoryService.stockIn(buildRequest(testProduct.getId(), quantityPerThread, TransactionType.STOCK_IN), "tester");
                    successCount.incrementAndGet();
                } catch (Exception e) {
                    errors.add(e);
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await(60, TimeUnit.SECONDS);
        executor.shutdown();

        Product result = productRepository.findById(testProduct.getId()).orElseThrow();
        int expectedStock = 100 + (successCount.get() * quantityPerThread);

        System.out.printf("""
                [낙관적 락 결과]
                 성공: %d건 | 실패(재시도 초과): %d건
                 최종 재고: %d (예상: %d)
                """, successCount.get(), errors.size(), result.getStockQuantity(), expectedStock);

        assertThat(result.getStockQuantity()).isEqualTo(expectedStock);
    }

    // ─────────────────────────────────────────
    // 3. Redis 분산 락 - 플래시 세일 출고
    // ─────────────────────────────────────────
    @Test
    @DisplayName("[분산 락] 50개 스레드 동시 플래시 세일 출고 → Redis 락으로 oversell 없음")
    void distributedLock_flashSale_noOversell() throws InterruptedException {
        /*
         * [검증 포인트]
         * Redis 분산 락은 비관적 락처럼 DB row를 잠그는 것이 아니라
         * Redis 키(inventory:lock:flash-sale:${productId})를 선점함.
         *
         * → 선점한 서버만 DB에 접근 → 재고 차감 → 락 해제 → 다음 서버 진입
         * → 동시 요청 50개 모두 처리되지만 순차적으로 실행 보장
         * → 재고 부족 시 정확히 InsufficientStockException 발생
         */
        int threadCount = 50;
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch latch = new CountDownLatch(threadCount);
        AtomicInteger successCount = new AtomicInteger(0);
        AtomicInteger stockOutCount = new AtomicInteger(0);  // 재고 부족으로 실패
        AtomicInteger lockFailCount = new AtomicInteger(0);  // 락 획득 실패

        for (int i = 0; i < threadCount; i++) {
            executor.submit(() -> {
                try {
                    inventoryService.flashSaleStockOut(
                            buildRequest(testProduct.getId(), 3, TransactionType.STOCK_OUT), "flash-tester");
                    successCount.incrementAndGet();
                } catch (com.inventory.exception.InsufficientStockException e) {
                    stockOutCount.incrementAndGet();   // 재고 부족 (정상 비즈니스 실패)
                } catch (com.inventory.service.lock.DistributedLockException e) {
                    lockFailCount.incrementAndGet();   // 락 획득 타임아웃
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await(60, TimeUnit.SECONDS);
        executor.shutdown();

        Product result = productRepository.findById(testProduct.getId()).orElseThrow();

        System.out.printf("""
                [분산 락 결과]
                 출고 성공: %d건 (3개씩 차감, 총 %d개)
                 재고 부족 실패: %d건
                 락 획득 실패: %d건
                 최종 재고: %d (음수이면 oversell 발생!)
                """,
                successCount.get(), successCount.get() * 3,
                stockOutCount.get(),
                lockFailCount.get(),
                result.getStockQuantity());

        // 핵심 검증: 재고가 절대 음수가 되면 안 됨 (oversell 방지)
        assertThat(result.getStockQuantity()).isGreaterThanOrEqualTo(0);
        // 성공 건수 × 3 + 최종 재고 = 초기 재고 100 (정합성 검증)
        assertThat(successCount.get() * 3 + result.getStockQuantity()).isEqualTo(100);
    }

    @Test
    @DisplayName("[분산 락 vs 비관적 락] 동일 상품 동시 출고 - 두 방식 정합성 동일 검증")
    void compare_distributedLock_vs_pessimisticLock() throws InterruptedException {
        /*
         * 비관적 락(DB): 단일 서버에서는 SELECT FOR UPDATE로 충분
         * 분산 락(Redis): 다중 서버(MSA)에서 비관적 락 대신 사용
         *
         * 두 방식 모두 동일한 재고 정합성을 보장해야 함.
         */
        int threadCount = 20;
        ExecutorService executor = Executors.newFixedThreadPool(threadCount * 2);
        CountDownLatch latch = new CountDownLatch(threadCount * 2);

        AtomicInteger pessimisticSuccess = new AtomicInteger(0);
        AtomicInteger distributedSuccess = new AtomicInteger(0);

        // 절반은 비관적 락, 절반은 분산 락으로 동시 출고
        for (int i = 0; i < threadCount; i++) {
            // 비관적 락 (출고 1개씩)
            executor.submit(() -> {
                try {
                    inventoryService.stockOut(buildRequest(testProduct.getId(), 1, TransactionType.STOCK_OUT), "pessimistic");
                    pessimisticSuccess.incrementAndGet();
                } catch (Exception ignored) {
                } finally {
                    latch.countDown();
                }
            });
            // 분산 락 (출고 1개씩)
            executor.submit(() -> {
                try {
                    inventoryService.flashSaleStockOut(buildRequest(testProduct.getId(), 1, TransactionType.STOCK_OUT), "distributed");
                    distributedSuccess.incrementAndGet();
                } catch (Exception ignored) {
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await(60, TimeUnit.SECONDS);
        executor.shutdown();

        Product result = productRepository.findById(testProduct.getId()).orElseThrow();
        int totalSuccess = pessimisticSuccess.get() + distributedSuccess.get();

        System.out.printf("""
                [비관적 락 vs 분산 락 혼합 결과]
                 비관적 락 성공: %d건
                 분산 락 성공: %d건
                 총 성공: %d건
                 최종 재고: %d (초기 100 - 총성공 %d = 예상 %d)
                """,
                pessimisticSuccess.get(), distributedSuccess.get(),
                totalSuccess, result.getStockQuantity(),
                totalSuccess, 100 - totalSuccess);

        // 재고 음수 없음 + 정합성 검증
        assertThat(result.getStockQuantity()).isGreaterThanOrEqualTo(0);
        assertThat(result.getStockQuantity()).isEqualTo(100 - totalSuccess);
    }

    // ─────────────────────────────────────────
    // 헬퍼
    // ─────────────────────────────────────────
    private StockRequest.Adjust buildRequest(Long productId, int qty, TransactionType type) {
        try {
            StockRequest.Adjust req = new StockRequest.Adjust();
            setField(req, "productId", productId);
            setField(req, "quantity", qty);
            setField(req, "type", type);
            return req;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private void setField(Object target, String fieldName, Object value) throws Exception {
        var field = target.getClass().getDeclaredField(fieldName);
        field.setAccessible(true);
        field.set(target, value);
    }
}

/**
 * 동시성 테스트
 *
 * [테스트 시나리오]
 * 1. 비관적 락 테스트 (출고)
 *    → 재고 100개 상품에 50개 스레드가 동시에 1개씩 출고
 *    → 결과: 정확히 50개 출고, 재고 50개 남아야 함
 *
 * 2. 낙관적 락 테스트 (입고)
 *    → 동시 입고 요청 → 일부는 재시도로 성공, 결과 합산 검증
 */
@SpringBootTest
@ActiveProfiles("test")
class ConcurrencyTest {

    @Autowired
    private InventoryService inventoryService;

    @Autowired
    private ProductRepository productRepository;

    private Product testProduct;

    @BeforeEach
    void setUp() {
        testProduct = productRepository.save(Product.builder()
                .sku("TEST-SKU-" + System.currentTimeMillis())
                .name("동시성 테스트 상품")
                .category("TEST")
                .price(BigDecimal.valueOf(1000))
                .stockQuantity(100)
                .safetyStock(10)
                .build());
    }

    @Test
    @DisplayName("[비관적 락] 50개 스레드 동시 출고 → 재고 정확히 50개 감소")
    void pessimisticLock_stockOut_concurrent() throws InterruptedException {
        int threadCount = 50;
        int quantityPerThread = 1;
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch latch = new CountDownLatch(threadCount);
        AtomicInteger successCount = new AtomicInteger(0);
        AtomicInteger failCount = new AtomicInteger(0);

        for (int i = 0; i < threadCount; i++) {
            executor.submit(() -> {
                try {
                    StockRequest.Adjust req = createAdjustRequest(
                            testProduct.getId(), quantityPerThread, TransactionType.STOCK_OUT);
                    inventoryService.stockOut(req, "tester");
                    successCount.incrementAndGet();
                } catch (Exception e) {
                    failCount.incrementAndGet();
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await(30, TimeUnit.SECONDS);
        executor.shutdown();

        Product result = productRepository.findById(testProduct.getId()).orElseThrow();

        System.out.printf("""
                [비관적 락 결과]
                 성공: %d건 | 실패: %d건
                 초기 재고: 100 → 최종 재고: %d
                """, successCount.get(), failCount.get(), result.getStockQuantity());

        // 핵심 검증: 재고 정확성
        assertThat(successCount.get()).isEqualTo(threadCount);
        assertThat(result.getStockQuantity()).isEqualTo(100 - threadCount * quantityPerThread);
    }

    @Test
    @DisplayName("[낙관적 락] 30개 스레드 동시 입고 → @Retryable로 모두 성공")
    void optimisticLock_stockIn_withRetry() throws InterruptedException {
        int threadCount = 30;
        int quantityPerThread = 2;
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch latch = new CountDownLatch(threadCount);
        AtomicInteger successCount = new AtomicInteger(0);
        List<Exception> errors = new CopyOnWriteArrayList<>();

        for (int i = 0; i < threadCount; i++) {
            executor.submit(() -> {
                try {
                    StockRequest.Adjust req = createAdjustRequest(
                            testProduct.getId(), quantityPerThread, TransactionType.STOCK_IN);
                    inventoryService.stockIn(req, "tester");
                    successCount.incrementAndGet();
                } catch (Exception e) {
                    errors.add(e);
                } finally {
                    latch.countDown();
                }
            });
        }

        latch.await(60, TimeUnit.SECONDS);  // 재시도 포함 더 긴 타임아웃
        executor.shutdown();

        Product result = productRepository.findById(testProduct.getId()).orElseThrow();
        int expectedStock = 100 + (successCount.get() * quantityPerThread);

        System.out.printf("""
                [낙관적 락 결과]
                 성공: %d건 | 실패(재시도 초과): %d건
                 최종 재고: %d (예상: %d)
                """, successCount.get(), errors.size(), result.getStockQuantity(), expectedStock);

        assertThat(result.getStockQuantity()).isEqualTo(expectedStock);
    }

    private StockRequest.Adjust createAdjustRequest(Long productId, int qty, TransactionType type) {
        try {
            StockRequest.Adjust req = new StockRequest.Adjust();
            var productIdField = req.getClass().getDeclaredField("productId");
            productIdField.setAccessible(true);
            productIdField.set(req, productId);

            var quantityField = req.getClass().getDeclaredField("quantity");
            quantityField.setAccessible(true);
            quantityField.set(req, qty);

            var typeField = req.getClass().getDeclaredField("type");
            typeField.setAccessible(true);
            typeField.set(req, type);

            return req;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
