package com.inventory.controller;

import com.inventory.dto.request.StockRequest;
import com.inventory.dto.response.ApiResponse;
import com.inventory.dto.response.StockTransactionResponse;
import com.inventory.service.InventoryService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.core.userdetails.UserDetails;
import org.springframework.web.bind.annotation.*;

import java.security.Principal;

@Tag(name = "Stock", description = "재고 입출고 API")
@SecurityRequirement(name = "bearerAuth")
@RestController
@RequestMapping("/api/stock")
@RequiredArgsConstructor
public class StockController {

    private final InventoryService inventoryService;

    @Operation(summary = "재고 출고 [비관적 락]",
               description = "SELECT FOR UPDATE로 row 잠금 → 동시 요청 직렬화 처리. 재고 부족 시 409 반환.")
    @PostMapping("/out")
    public ApiResponse<StockTransactionResponse> stockOut(
            @Valid @RequestBody StockRequest.Adjust request,
            Principal principal) {
        return ApiResponse.ok(inventoryService.stockOut(request, principal.getName()));
    }

    @Operation(summary = "재고 입고 [낙관적 락 + 재시도]",
               description = "@Version 충돌 시 최대 3회 자동 재시도 (100ms 간격 지수 백오프)")
    @PostMapping("/in")
    public ApiResponse<StockTransactionResponse> stockIn(
            @Valid @RequestBody StockRequest.Adjust request,
            Principal principal) {
        return ApiResponse.ok(inventoryService.stockIn(request, principal.getName()));
    }

    @Operation(summary = "재고 조정 [낙관적 락]",
               description = "절대값 지정 방식 재고 조정. 낙관적 락으로 처리.")
    @PostMapping("/adjust")
    public ApiResponse<StockTransactionResponse> adjust(
            @Valid @RequestBody StockRequest.Adjust request,
            Principal principal) {
        return ApiResponse.ok(inventoryService.adjustStock(request, principal.getName()));
    }

    @Operation(summary = "플래시 세일 출고 [Redis 분산 락 - AOP 방식]",
               description = """
                   Redisson RLock으로 Redis에 분산 락 획득 후 재고 차감.
                   - 다중 WAS 인스턴스 환경에서 전역 직렬화 보장
                   - DB 커넥션 없이 Redis 락 대기 → 커넥션 풀 고갈 방지
                   - Pub/Sub 기반 대기 (스핀 X) → CPU 효율적
                   - waitTime=5s 초과 시 423(Locked) 반환
                   """)
    @PostMapping("/flash-sale")
    public ApiResponse<StockTransactionResponse> flashSale(
            @Valid @RequestBody StockRequest.Adjust request,
            Principal principal) {
        return ApiResponse.ok(inventoryService.flashSaleStockOut(request, principal.getName()));
    }

    @Operation(summary = "분산 환경 출고 [Redis 분산 락 - 직접 호출 방식]",
               description = """
                   DistributedLockService를 직접 호출하는 방식.
                   AOP 어노테이션으로 표현하기 어려운 동적 키 생성이나
                   복수 락 순차 획득 로직에 적합.
                   """)
    @PostMapping("/distributed-out")
    public ApiResponse<StockTransactionResponse> distributedOut(
            @Valid @RequestBody StockRequest.Adjust request,
            Principal principal) {
        return ApiResponse.ok(inventoryService.distributedStockOut(request, principal.getName()));
    }
}
