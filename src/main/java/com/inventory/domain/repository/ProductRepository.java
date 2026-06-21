package com.inventory.domain.repository;

import com.inventory.domain.entity.Product;
import jakarta.persistence.LockModeType;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.jpa.repository.QueryHints;
import org.springframework.data.repository.query.Param;

import jakarta.persistence.QueryHint;
import java.util.List;
import java.util.Optional;

public interface ProductRepository extends JpaRepository<Product, Long> {

    Optional<Product> findBySku(String sku);

    Page<Product> findByCategory(String category, Pageable pageable);

    /**
     * [비관적 락] 재고 차감/증가처럼 동시 충돌 위험이 높은 연산에 사용
     *
     * SELECT ... FOR UPDATE 쿼리 실행.
     * 해당 row를 다른 트랜잭션이 읽거나 수정하지 못하도록 락 획득.
     * 타임아웃은 application.yml의 pessimistic-timeout 설정으로 제어.
     */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @QueryHints({@QueryHint(name = "jakarta.persistence.lock.timeout", value = "5000")})
    @Query("SELECT p FROM Product p WHERE p.id = :id")
    Optional<Product> findByIdWithPessimisticLock(@Param("id") Long id);

    /**
     * [낙관적 락] 상품 정보 수정 등 충돌이 드문 연산에 사용
     *
     * @Version 필드가 자동으로 낙관적 락을 처리하므로 별도 어노테이션 불필요.
     * 충돌 시 ObjectOptimisticLockingFailureException 발생 → @Retryable로 재시도.
     */
    @Query("SELECT p FROM Product p WHERE p.id = :id")
    Optional<Product> findByIdWithOptimisticLock(@Param("id") Long id);

    // 안전 재고 미만 상품 목록 (알림/배치 처리용)
    @Query("SELECT p FROM Product p WHERE p.stockQuantity <= p.safetyStock ORDER BY p.stockQuantity ASC")
    List<Product> findLowStockProducts();

    // 배치 처리용 커서 기반 페이징 (대용량 처리 시 메모리 효율)
    @Query("SELECT p FROM Product p WHERE p.id > :lastId ORDER BY p.id ASC")
    List<Product> findNextBatch(@Param("lastId") Long lastId, Pageable pageable);

    // 카테고리별 집계
    @Query("SELECT p.category, COUNT(p), SUM(p.stockQuantity) FROM Product p GROUP BY p.category")
    List<Object[]> findStockSummaryByCategory();
}
