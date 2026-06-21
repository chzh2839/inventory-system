package com.inventory.service.batch;

import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
public class StockImportItemDto {
    private String sku;
    private String transactionType;
    private Integer quantity;
    private String reason;
}
