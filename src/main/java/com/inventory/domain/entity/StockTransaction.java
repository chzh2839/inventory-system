package com.inventory.domain.entity;

import com.inventory.domain.enums.TransactionType;
import jakarta.persistence.*;
import lombok.*;
import org.springframework.data.annotation.CreatedDate;
import org.springframework.data.jpa.domain.support.AuditingEntityListener;

import java.time.LocalDateTime;

/**
 * 재고 트랜잭션 이력 엔티티
 * - 모든 입출고/조정 이력을 기록 (불변 데이터)
 * - 대용량 누적 데이터 → Spring Batch Chunk 처리 대상
 */
@Entity
@Table(name = "stock_transactions", indexes = {
        @Index(name = "idx_tx_product_id", columnList = "product_id"),
        @Index(name = "idx_tx_created_at", columnList = "created_at"),
        @Index(name = "idx_tx_type", columnList = "transaction_type")
})
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
@EntityListeners(AuditingEntityListener.class)
public class StockTransaction {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "product_id", nullable = false)
    private Product product;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 20)
    private TransactionType transactionType;

    @Column(nullable = false)
    private Integer quantity;

    @Column(nullable = false)
    private Integer stockBefore;  // 처리 전 재고

    @Column(nullable = false)
    private Integer stockAfter;   // 처리 후 재고

    private String reason;        // 사유

    @Column(length = 50)
    private String processedBy;   // 처리자 (username)

    @CreatedDate
    @Column(updatable = false)
    private LocalDateTime createdAt;

    @Builder
    public StockTransaction(Product product, TransactionType transactionType,
                            Integer quantity, Integer stockBefore, Integer stockAfter,
                            String reason, String processedBy) {
        this.product = product;
        this.transactionType = transactionType;
        this.quantity = quantity;
        this.stockBefore = stockBefore;
        this.stockAfter = stockAfter;
        this.reason = reason;
        this.processedBy = processedBy;
    }
}
