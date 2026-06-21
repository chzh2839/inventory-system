package com.inventory.exception;

public class InsufficientStockException extends RuntimeException {
    public InsufficientStockException(String sku, int current, int requested) {
        super(String.format("재고 부족: SKU=%s, 현재재고=%d, 요청수량=%d", sku, current, requested));
    }
}
