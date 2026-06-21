package com.inventory.domain.repository;

import com.inventory.domain.entity.StockTransaction;
import com.inventory.domain.enums.TransactionType;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.LocalDateTime;
import java.util.List;

public interface StockTransactionRepository extends JpaRepository<StockTransaction, Long> {

    Page<StockTransaction> findByProductId(Long productId, Pageable pageable);

    // 기간별 이력 조회 (배치 처리 대상 선정)
    @Query("SELECT t FROM StockTransaction t WHERE t.createdAt BETWEEN :from AND :to ORDER BY t.createdAt ASC")
    List<StockTransaction> findByDateRange(
            @Param("from") LocalDateTime from,
            @Param("to") LocalDateTime to);

    // 배치 처리용 커서 기반 페이징
    @Query("SELECT t FROM StockTransaction t WHERE t.id > :lastId AND t.createdAt < :before ORDER BY t.id ASC")
    List<StockTransaction> findNextBatchForArchive(
            @Param("lastId") Long lastId,
            @Param("before") LocalDateTime before,
            Pageable pageable);

    // 기간별 타입별 집계
    @Query("SELECT t.transactionType, SUM(t.quantity) FROM StockTransaction t " +
           "WHERE t.product.id = :productId AND t.createdAt BETWEEN :from AND :to " +
           "GROUP BY t.transactionType")
    List<Object[]> aggregateByTypeAndPeriod(
            @Param("productId") Long productId,
            @Param("from") LocalDateTime from,
            @Param("to") LocalDateTime to);

    long countByCreatedAtBefore(LocalDateTime before);
}
