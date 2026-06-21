package com.inventory.exception;

import com.inventory.dto.response.ApiResponse;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@Slf4j
@RestControllerAdvice
public class GlobalExceptionHandler {

    @ExceptionHandler(ProductNotFoundException.class)
    @ResponseStatus(HttpStatus.NOT_FOUND)
    public ApiResponse<Void> handleProductNotFound(ProductNotFoundException e) {
        return ApiResponse.error(e.getMessage());
    }

    @ExceptionHandler(InsufficientStockException.class)
    @ResponseStatus(HttpStatus.CONFLICT)
    public ApiResponse<Void> handleInsufficientStock(InsufficientStockException e) {
        log.warn("[재고 부족] {}", e.getMessage());
        return ApiResponse.error(e.getMessage());
    }

    /**
     * 낙관적 락 충돌 후 재시도 모두 실패 시 최종 예외
     * @Retryable maxAttempts 초과 시 여기로 도달
     */
    @ExceptionHandler(ObjectOptimisticLockingFailureException.class)
    @ResponseStatus(HttpStatus.CONFLICT)
    public ApiResponse<Void> handleOptimisticLock(ObjectOptimisticLockingFailureException e) {
        log.warn("[낙관적 락 충돌] 재시도 초과: {}", e.getMessage());
        return ApiResponse.error("다른 요청과 충돌이 발생했습니다. 잠시 후 다시 시도해주세요.");
    }

    /**
     * Redis 분산 락 획득 실패 (waitTime 초과)
     * 플래시 세일 등 극단적 트래픽 집중 시 발생
     * 423 Locked: 리소스가 다른 프로세스에 의해 잠겨 있음
     */
    @ExceptionHandler(com.inventory.service.lock.DistributedLockException.class)
    @ResponseStatus(HttpStatus.LOCKED)
    public ApiResponse<Void> handleDistributedLock(com.inventory.service.lock.DistributedLockException e) {
        log.warn("[분산 락 획득 실패] {}", e.getMessage());
        return ApiResponse.error("현재 요청이 많아 처리 중입니다. 잠시 후 다시 시도해주세요.");
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    @ResponseStatus(HttpStatus.BAD_REQUEST)
    public ApiResponse<Void> handleValidation(MethodArgumentNotValidException e) {
        String message = e.getBindingResult().getFieldErrors().stream()
                .map(fe -> fe.getField() + ": " + fe.getDefaultMessage())
                .findFirst()
                .orElse("유효성 검사 실패");
        return ApiResponse.error(message);
    }

    @ExceptionHandler(IllegalArgumentException.class)
    @ResponseStatus(HttpStatus.BAD_REQUEST)
    public ApiResponse<Void> handleIllegalArgument(IllegalArgumentException e) {
        return ApiResponse.error(e.getMessage());
    }

    @ExceptionHandler(Exception.class)
    @ResponseStatus(HttpStatus.INTERNAL_SERVER_ERROR)
    public ApiResponse<Void> handleGeneral(Exception e) {
        log.error("[서버 오류]", e);
        return ApiResponse.error("서버 내부 오류가 발생했습니다.");
    }
}
