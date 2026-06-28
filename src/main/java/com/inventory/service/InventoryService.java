package com.inventory.service;

import com.inventory.domain.entity.Product;
import com.inventory.domain.entity.StockTransaction;
import com.inventory.domain.enums.TransactionType;
import com.inventory.domain.repository.ProductRepository;
import com.inventory.domain.repository.StockTransactionRepository;
import com.inventory.dto.request.StockRequest;
import com.inventory.dto.response.StockTransactionResponse;
import com.inventory.exception.InsufficientStockException;
import com.inventory.exception.ProductNotFoundException;
import com.inventory.service.lock.DistributedLock;
import com.inventory.service.lock.DistributedLockService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.retry.annotation.Backoff;
import org.springframework.retry.annotation.Retryable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * 재고 조정 서비스
 *
 * ┌──────────────────────────────────────────────────────────────────────┐
 * │  동시성 처리 전략 분기                                                  │
 * │                                                                       │
 * │  STOCK_OUT (출고)         → 비관적 락 (SELECT FOR UPDATE)             │
 * │  ├── 일반 출고: DB row 선점, 단일 서버 환경에 적합                      │
 * │  └── 커넥션 유지 중 락 보유 → 커넥션 풀 압박 가능                       │
 * │                                                                       │
 * │  STOCK_IN (입고)          → 낙관적 락 (@Version + @Retryable)         │
 * │  ├── 재고 증가로 충돌 위험 낮음                                         │
 * │  └── 충돌 시 자동 재시도 → UX 영향 최소화                              │
 * │                                                                       │
 * │  ADJUSTMENT (재고 조정)   → 낙관적 락 (소량 단건)                      │
 * │                                                                       │
 * │  플래시 세일 / 이벤트 출고  → Redis 분산 락 (Redisson RLock)           │
 * │  ├── 다중 WAS 인스턴스 배포 환경에서 전역 직렬화 보장                   │
 * │  ├── DB 커넥션 없이 락 대기 → 커넥션 풀 고갈 방지                      │
 * │  └── Pub/Sub 기반 대기 → 스핀 루프 없이 CPU 효율적                    │
 * └──────────────────────────────────────────────────────────────────────┘
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class InventoryService {

    private final ProductRepository productRepository;
    private final StockTransactionRepository transactionRepository;
    private final DistributedLockService distributedLockService;
    private final PlatformTransactionManager transactionManager;

    // ─────────────────────────────────────────
    // [비관적 락] 출고 처리
    // 동시 요청이 많은 경우 먼저 락을 잡은 트랜잭션만 진행
    // ─────────────────────────────────────────
    @Transactional
    public StockTransactionResponse stockOut(StockRequest.Adjust request, String processedBy) {
        log.info("[비관적 락] 출고 처리 시작 - productId={}, qty={}", request.getProductId(), request.getQuantity());

        // SELECT ... FOR UPDATE: 다른 트랜잭션이 이 row를 읽지 못하도록 잠금
        Product product = productRepository.findByIdWithPessimisticLock(request.getProductId())
                .orElseThrow(() -> new ProductNotFoundException(request.getProductId()));

        int stockBefore = product.getStockQuantity();

        try {
            product.decreaseStock(request.getQuantity());
        } catch (IllegalStateException e) {
            throw new InsufficientStockException(product.getSku(), stockBefore, request.getQuantity());
        }

        StockTransaction tx = buildTransaction(product, TransactionType.STOCK_OUT,
                request.getQuantity(), stockBefore, product.getStockQuantity(),
                request.getReason(), processedBy);

        transactionRepository.save(tx);

        log.info("[비관적 락] 출고 완료 - SKU={}, {}→{}", product.getSku(), stockBefore, product.getStockQuantity());
        return StockTransactionResponse.from(tx);
    }

    // ─────────────────────────────────────────
    // [낙관적 락] 입고 처리 + 충돌 시 자동 재시도
    // @Retryable: ObjectOptimisticLockingFailureException 발생 시 최대 3회, 100ms 간격 재시도
    // ─────────────────────────────────────────
    @Retryable(
            retryFor = {org.springframework.orm.ObjectOptimisticLockingFailureException.class},
            maxAttempts = 3,
            backoff = @Backoff(delay = 100, multiplier = 2)
    )
    @Transactional
    public StockTransactionResponse stockIn(StockRequest.Adjust request, String processedBy) {
        log.info("[낙관적 락] 입고 처리 시작 - productId={}, qty={}", request.getProductId(), request.getQuantity());

        // 낙관적 락: @Version이 있으므로 일반 조회로 충분
        // UPDATE 시 WHERE id=? AND version=? 조건이 자동 추가됨
        Product product = productRepository.findByIdWithOptimisticLock(request.getProductId())
                .orElseThrow(() -> new ProductNotFoundException(request.getProductId()));

        int stockBefore = product.getStockQuantity();
        product.increaseStock(request.getQuantity());

        StockTransaction tx = buildTransaction(product, TransactionType.STOCK_IN,
                request.getQuantity(), stockBefore, product.getStockQuantity(),
                request.getReason(), processedBy);

        transactionRepository.save(tx);

        log.info("[낙관적 락] 입고 완료 - SKU={}, {}→{}", product.getSku(), stockBefore, product.getStockQuantity());
        return StockTransactionResponse.from(tx);
    }

    // ─────────────────────────────────────────
    // [낙관적 락] 재고 조정 (소량 단건 조정)
    // ─────────────────────────────────────────
    @Retryable(
            retryFor = {org.springframework.orm.ObjectOptimisticLockingFailureException.class},
            maxAttempts = 3,
            backoff = @Backoff(delay = 100)
    )
    @Transactional
    public StockTransactionResponse adjustStock(StockRequest.Adjust request, String processedBy) {
        Product product = productRepository.findByIdWithOptimisticLock(request.getProductId())
                .orElseThrow(() -> new ProductNotFoundException(request.getProductId()));

        int stockBefore = product.getStockQuantity();
        int newStock = request.getQuantity(); // ADJUSTMENT는 절대값으로 설정
        int diff = newStock - stockBefore;

        if (diff > 0) {
            product.increaseStock(diff);
        } else if (diff < 0) {
            product.decreaseStock(-diff);
        }

        StockTransaction tx = buildTransaction(product, TransactionType.ADJUSTMENT,
                Math.abs(diff), stockBefore, product.getStockQuantity(),
                request.getReason(), processedBy);

        transactionRepository.save(tx);
        return StockTransactionResponse.from(tx);
    }

    /**
     * 동시성 타입에 따른 라우팅 메서드
     * 컨트롤러에서 단일 진입점으로 사용 가능
     */
    public StockTransactionResponse processStock(StockRequest.Adjust request, String processedBy) {
        return switch (request.getType()) {
            case STOCK_OUT  -> stockOut(request, processedBy);      // 비관적 락
            case STOCK_IN   -> stockIn(request, processedBy);       // 낙관적 락 + 재시도
            case ADJUSTMENT -> adjustStock(request, processedBy);   // 낙관적 락 + 재시도
        };
    }

    // ─────────────────────────────────────────────────────────
    // [Redis 분산 락] 플래시 세일 / 이벤트 재고 차감
    //
    // 비관적 락과의 차이:
    //  - 비관적 락: DB 커넥션 유지하며 락 보유 (커넥션 고갈 위험)
    //  - 분산 락:   Redis 락 → DB 접근 → 커넥션 즉시 반납
    //               → 다중 서버에서도 Redis 하나로 전역 직렬화
    //
    // @DistributedLock AOP 방식과 직접 호출 방식 두 가지 제공
    // ─────────────────────────────────────────────────────────

    /**
     * AOP 어노테이션 방식 - 플래시 세일 재고 차감
     * @DistributedLock 이 감싸는 순서:
     *   [락 획득] → [@Transactional 시작] → [차감] → [커밋] → [락 해제]
     */
    @DistributedLock(key = "#request.productId", prefix = "flash-sale", waitTime = 5000, leaseTime = 10000)
    @Transactional
    public StockTransactionResponse flashSaleStockOut(StockRequest.Adjust request, String processedBy) {
        log.info("[분산 락 AOP] 플래시 세일 출고 시작 - productId={}, qty={}",
                request.getProductId(), request.getQuantity());

        // 분산 락으로 보호되므로 일반 조회로 충분 (비관적 락 불필요)
        Product product = productRepository.findById(request.getProductId())
                .orElseThrow(() -> new ProductNotFoundException(request.getProductId()));

        int stockBefore = product.getStockQuantity();

        try {
            product.decreaseStock(request.getQuantity());
        } catch (IllegalStateException e) {
            throw new InsufficientStockException(product.getSku(), stockBefore, request.getQuantity());
        }

        StockTransaction tx = buildTransaction(product, TransactionType.STOCK_OUT,
                request.getQuantity(), stockBefore, product.getStockQuantity(),
                request.getReason(), processedBy);

        transactionRepository.save(tx);

        log.info("[분산 락 AOP] 플래시 세일 출고 완료 - SKU={}, {}→{}",
                product.getSku(), stockBefore, product.getStockQuantity());
        return StockTransactionResponse.from(tx);
    }

    /**
     * 직접 호출 방식 - 다중 상품 묶음 처리 (AOP 어노테이션으로는 복잡한 키 생성 불가한 경우)
     * 예: 장바구니 일괄 출고 시 상품별로 순차적 분산 락 획득
     *
     * [락-트랜잭션 순서]
     * ❌ 이전: @Transactional(외부) → 락 획득 → 락 해제 → 커밋
     *          → 락 해제 후 미커밋 상태에서 다음 스레드가 진입 → @Version 충돌
     * ✅ 수정: 락 획득 → TransactionTemplate(내부) → 커밋 → 락 해제
     *          → 커밋 완료 후 락 해제 → 다음 스레드가 최신 데이터 읽음
     */
    public StockTransactionResponse distributedStockOut(StockRequest.Adjust request, String processedBy) {
        log.info("[분산 락 직접] 출고 시작 - productId={}, qty={}",
                request.getProductId(), request.getQuantity());

        String lockKey = distributedLockService.productLockKey("stock-out", request.getProductId());

        return distributedLockService.executeWithLock(lockKey, () ->
            new TransactionTemplate(transactionManager).execute(status -> {
                Product product = productRepository.findById(request.getProductId())
                        .orElseThrow(() -> new ProductNotFoundException(request.getProductId()));

                int stockBefore = product.getStockQuantity();

                try {
                    product.decreaseStock(request.getQuantity());
                } catch (IllegalStateException e) {
                    throw new InsufficientStockException(product.getSku(), stockBefore, request.getQuantity());
                }

                StockTransaction tx = buildTransaction(product, TransactionType.STOCK_OUT,
                        request.getQuantity(), stockBefore, product.getStockQuantity(),
                        request.getReason(), processedBy);

                transactionRepository.save(tx);

                log.info("[분산 락 직접] 출고 완료 - SKU={}, {}→{}",
                        product.getSku(), stockBefore, product.getStockQuantity());
                return StockTransactionResponse.from(tx);
            })
        );
    }

    private StockTransaction buildTransaction(Product product, TransactionType type,
                                               int quantity, int before, int after,
                                               String reason, String processedBy) {
        return StockTransaction.builder()
                .product(product)
                .transactionType(type)
                .quantity(quantity)
                .stockBefore(before)
                .stockAfter(after)
                .reason(reason)
                .processedBy(processedBy)
                .build();
    }
}
