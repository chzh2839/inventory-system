package com.inventory.dto.request;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.Getter;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;

public class ProductRequest {

    @Getter
    @NoArgsConstructor
    public static class Create {
        @NotBlank(message = "SKU는 필수입니다.")
        private String sku;

        @NotBlank(message = "상품명은 필수입니다.")
        private String name;

        private String category;

        @NotNull
        @Min(0)
        private BigDecimal price;

        @Min(0)
        private Integer stockQuantity = 0;

        @Min(0)
        private Integer safetyStock = 0;
    }

    @Getter
    @NoArgsConstructor
    public static class Update {
        private String name;
        private String category;
        private BigDecimal price;
        private Integer safetyStock;
    }
}
