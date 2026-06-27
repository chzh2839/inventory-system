package com.inventory.dto.request;

import com.inventory.domain.enums.TransactionType;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;

public class StockRequest {

    @Getter
    @NoArgsConstructor
    public static class Adjust {
        @NotNull
        private Long productId;

        @NotNull
        @Min(value = 1, message = "수량은 1 이상이어야 합니다.")
        private Integer quantity;

        @NotNull
        private TransactionType type;

        private String reason;

        @Builder
        public Adjust(Long productId, Integer quantity, TransactionType type, String reason) {
            this.productId = productId;
            this.quantity = quantity;
            this.type = type;
            this.reason = reason;
        }
    }

    @Getter
    @NoArgsConstructor
    public static class BulkAdjust {
        @NotNull
        private String csvFilePath;   // 배치 처리 입력 파일 경로

        private Integer chunkSize = 1000;  // 기본 청크 사이즈
    }
}
