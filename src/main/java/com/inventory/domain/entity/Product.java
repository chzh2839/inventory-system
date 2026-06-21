package com.inventory.domain.entity;

import jakarta.persistence.*;
import lombok.*;
import org.springframework.data.annotation.CreatedDate;
import org.springframework.data.annotation.LastModifiedDate;
import org.springframework.data.jpa.domain.support.AuditingEntityListener;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * 상품 엔티티
 *
 * [동시성 전략]
 * - @Version (낙관적 락): 상품 정보 수정(이름, 가격 등) 시 적용
 *   → 충돌이 드문 일반 수정에 적합. DB 락 없이 version 비교로 충돌 감지.
 *
 * - 비관적 락은 ProductRepository.findByIdWithPessimisticLock() 으로 별도 적용
 *   → 재고 차감처럼 동시 충돌 가능성이 높은 연산에만 선택적으로 사용.
 */
@Entity
@Table(name = "products", indexes = {
        @Index(name = "idx_product_sku", columnList = "sku"),
        @Index(name = "idx_product_category", columnList = "category")
})
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
@EntityListeners(AuditingEntityListener.class)
public class Product {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(unique = true, nullable = false, length = 50)
    private String sku;  // Stock Keeping Unit

    @Column(nullable = false, length = 200)
    private String name;

    @Column(length = 100)
    private String category;

    @Column(precision = 12, scale = 2)
    private BigDecimal price;

    @Column(nullable = false)
    private Integer stockQuantity = 0;

    @Column(nullable = false)
    private Integer safetyStock = 0;  // 안전 재고 (부족 알림 기준)

    /**
     * 낙관적 락 버전 필드
     * JPA가 UPDATE 시 WHERE version = ? 조건을 자동 추가.
     * 다른 트랜잭션이 먼저 수정했으면 OptimisticLockException 발생 → 재시도 로직으로 처리.
     */
    @Version
    private Long version;

    @CreatedDate
    @Column(updatable = false)
    private LocalDateTime createdAt;

    @LastModifiedDate
    private LocalDateTime updatedAt;

    @Builder
    public Product(String sku, String name, String category, BigDecimal price,
                   Integer stockQuantity, Integer safetyStock) {
        this.sku = sku;
        this.name = name;
        this.category = category;
        this.price = price;
        this.stockQuantity = stockQuantity != null ? stockQuantity : 0;
        this.safetyStock = safetyStock != null ? safetyStock : 0;
    }

    // ───── 도메인 메서드 ─────

    /**
     * 재고 차감 (비관적 락 환경에서 호출)
     * 이미 SELECT FOR UPDATE로 락이 걸린 상태에서 호출됨.
     */
    public void decreaseStock(int quantity) {
        if (this.stockQuantity < quantity) {
            throw new IllegalStateException(
                    String.format("재고 부족: 현재=%d, 요청=%d, SKU=%s",
                            this.stockQuantity, quantity, this.sku));
        }
        this.stockQuantity -= quantity;
    }

    /**
     * 재고 증가 (입고 처리)
     */
    public void increaseStock(int quantity) {
        if (quantity <= 0) {
            throw new IllegalArgumentException("입고 수량은 0보다 커야 합니다.");
        }
        this.stockQuantity += quantity;
    }

    /**
     * 상품 정보 수정 (낙관적 락 환경에서 호출)
     */
    public void updateInfo(String name, String category, BigDecimal price, Integer safetyStock) {
        if (name != null) this.name = name;
        if (category != null) this.category = category;
        if (price != null) this.price = price;
        if (safetyStock != null) this.safetyStock = safetyStock;
    }

    public boolean isLowStock() {
        return this.stockQuantity <= this.safetyStock;
    }
}
