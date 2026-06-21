package com.inventory.service;

import com.inventory.domain.entity.Product;
import com.inventory.domain.repository.ProductRepository;
import com.inventory.dto.request.ProductRequest;
import com.inventory.dto.response.ProductResponse;
import com.inventory.exception.ProductNotFoundException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.retry.annotation.Backoff;
import org.springframework.retry.annotation.Retryable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.stream.Collectors;

@Slf4j
@Service
@RequiredArgsConstructor
public class ProductService {

    private final ProductRepository productRepository;

    @Transactional
    public ProductResponse create(ProductRequest.Create request) {
        if (productRepository.findBySku(request.getSku()).isPresent()) {
            throw new IllegalArgumentException("이미 존재하는 SKU입니다: " + request.getSku());
        }

        Product product = Product.builder()
                .sku(request.getSku())
                .name(request.getName())
                .category(request.getCategory())
                .price(request.getPrice())
                .stockQuantity(request.getStockQuantity())
                .safetyStock(request.getSafetyStock())
                .build();

        return ProductResponse.from(productRepository.save(product));
    }

    @Transactional(readOnly = true)
    public ProductResponse findById(Long id) {
        return productRepository.findById(id)
                .map(ProductResponse::from)
                .orElseThrow(() -> new ProductNotFoundException(id));
    }

    @Transactional(readOnly = true)
    public Page<ProductResponse> findAll(Pageable pageable) {
        return productRepository.findAll(pageable).map(ProductResponse::from);
    }

    @Transactional(readOnly = true)
    public List<ProductResponse> findLowStockProducts() {
        return productRepository.findLowStockProducts().stream()
                .map(ProductResponse::from)
                .collect(Collectors.toList());
    }

    /**
     * [낙관적 락] 상품 정보 수정
     * - 상품명, 카테고리, 가격, 안전재고 수정은 충돌 가능성이 낮음
     * - @Version이 UPDATE에 version 조건을 자동 추가
     * - 다른 사람이 같은 상품을 동시에 수정하면 OptimisticLockException → @Retryable 재시도
     */
    @Retryable(
            retryFor = {org.springframework.orm.ObjectOptimisticLockingFailureException.class},
            maxAttempts = 3,
            backoff = @Backoff(delay = 200, multiplier = 1.5)
    )
    @Transactional
    public ProductResponse update(Long id, ProductRequest.Update request) {
        Product product = productRepository.findByIdWithOptimisticLock(id)
                .orElseThrow(() -> new ProductNotFoundException(id));

        product.updateInfo(request.getName(), request.getCategory(),
                           request.getPrice(), request.getSafetyStock());

        return ProductResponse.from(product);
    }

    @Transactional
    public void delete(Long id) {
        Product product = productRepository.findById(id)
                .orElseThrow(() -> new ProductNotFoundException(id));
        productRepository.delete(product);
    }

    @Transactional(readOnly = true)
    public List<Object[]> getStockSummaryByCategory() {
        return productRepository.findStockSummaryByCategory();
    }
}
