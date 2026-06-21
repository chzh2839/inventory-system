package com.inventory.controller;

import com.inventory.dto.request.ProductRequest;
import com.inventory.dto.response.ApiResponse;
import com.inventory.dto.response.ProductResponse;
import com.inventory.service.ProductService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.web.PageableDefault;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@Tag(name = "Products", description = "상품 관리 API")
@SecurityRequirement(name = "bearerAuth")
@RestController
@RequestMapping("/api/products")
@RequiredArgsConstructor
public class ProductController {

    private final ProductService productService;

    @Operation(summary = "상품 등록")
    @PostMapping
    public ApiResponse<ProductResponse> create(@Valid @RequestBody ProductRequest.Create request) {
        return ApiResponse.ok(productService.create(request));
    }

    @Operation(summary = "상품 단건 조회")
    @GetMapping("/{id}")
    public ApiResponse<ProductResponse> findById(@PathVariable Long id) {
        return ApiResponse.ok(productService.findById(id));
    }

    @Operation(summary = "상품 목록 조회 (페이징)")
    @GetMapping
    public ApiResponse<Page<ProductResponse>> findAll(
            @PageableDefault(size = 20, sort = "id") Pageable pageable) {
        return ApiResponse.ok(productService.findAll(pageable));
    }

    @Operation(summary = "안전재고 미만 상품 목록")
    @GetMapping("/low-stock")
    public ApiResponse<List<ProductResponse>> getLowStock() {
        return ApiResponse.ok(productService.findLowStockProducts());
    }

    @Operation(summary = "상품 정보 수정 [낙관적 락]",
               description = "충돌 시 최대 3회 자동 재시도 (version 필드로 충돌 감지)")
    @PutMapping("/{id}")
    public ApiResponse<ProductResponse> update(
            @PathVariable Long id,
            @Valid @RequestBody ProductRequest.Update request) {
        return ApiResponse.ok(productService.update(id, request));
    }

    @Operation(summary = "상품 삭제 [ADMIN 전용]")
    @DeleteMapping("/{id}")
    public ApiResponse<Void> delete(@PathVariable Long id) {
        productService.delete(id);
        return ApiResponse.ok(null);
    }
}
