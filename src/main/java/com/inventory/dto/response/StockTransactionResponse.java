package com.inventory.dto.response;

import com.inventory.domain.entity.StockTransaction;
import com.inventory.domain.enums.TransactionType;
import lombok.Builder;
import lombok.Getter;

import java.time.LocalDateTime;

@Getter
@Builder
public class StockTransactionResponse {

    private Long id;
    private Long productId;
    private String productSku;
    private String productName;
    private TransactionType transactionType;
    private Integer quantity;
    private Integer stockBefore;
    private Integer stockAfter;
    private String reason;
    private String processedBy;
    private LocalDateTime createdAt;

    public static StockTransactionResponse from(StockTransaction tx) {
        return StockTransactionResponse.builder()
                .id(tx.getId())
                .productId(tx.getProduct().getId())
                .productSku(tx.getProduct().getSku())
                .productName(tx.getProduct().getName())
                .transactionType(tx.getTransactionType())
                .quantity(tx.getQuantity())
                .stockBefore(tx.getStockBefore())
                .stockAfter(tx.getStockAfter())
                .reason(tx.getReason())
                .processedBy(tx.getProcessedBy())
                .createdAt(tx.getCreatedAt())
                .build();
    }
}
