package com.inventory.service.batch;

import com.inventory.exception.InsufficientStockException;
import org.springframework.batch.core.step.skip.SkipPolicy;
import org.springframework.classify.BinaryExceptionClassifier;
import org.springframework.retry.RetryPolicy;
import org.springframework.retry.policy.CompositeRetryPolicy;
import org.springframework.retry.policy.NeverRetryPolicy;
import org.springframework.retry.policy.SimpleRetryPolicy;

import java.util.HashMap;
import java.util.Map;

/**
 * 배치 예외 분류 정책
 *
 * ┌─────────────────────────────────────────────────────────────────┐
 * │  예외 유형별 처리 전략                                             │
 * │                                                                  │
 * │  [재시도 O - Retry]                                              │
 * │   └── 일시적 인프라 오류 (DB 연결 끊김, 네트워크 타임아웃)          │
 * │       → 잠시 후 재시도하면 성공할 가능성이 높음                    │
 * │       → 최대 3회, 지수 백오프                                     │
 * │                                                                  │
 * │  [스킵 O - Skip]                                                 │
 * │   └── 데이터 오류 (존재하지 않는 SKU, 음수 수량, 형식 오류)        │
 * │       → 재시도해도 동일하게 실패 → 스킵 후 오류 로그 기록          │
 * │       → 최대 skipLimit(100건) 초과 시 Job 전체 실패              │
 * │                                                                  │
 * │  [재시도 X / 스킵 X - 즉시 실패]                                 │
 * │   └── 재고 부족 (InsufficientStockException)                    │
 * │       → 비즈니스 정책 위반 → 청크 롤백 후 Job 실패 처리           │
 * │       → 운영자 확인 후 수동 재처리 필요                           │
 * └─────────────────────────────────────────────────────────────────┘
 */
public class BatchRetryPolicy {

    /** 재시도 가능 예외 목록 + 최대 횟수 */
    public static RetryPolicy createRetryPolicy() {
        Map<Class<? extends Throwable>, Boolean> retryableExceptions = new HashMap<>();

        // 재시도 O: 일시적 인프라 오류
        retryableExceptions.put(org.springframework.dao.TransientDataAccessException.class, true);
        retryableExceptions.put(org.springframework.dao.QueryTimeoutException.class, true);
        retryableExceptions.put(java.net.SocketTimeoutException.class, true);

        // 재시도 X: 데이터 오류 (재시도해도 동일 결과)
        retryableExceptions.put(IllegalArgumentException.class, false);
        retryableExceptions.put(InsufficientStockException.class, false);

        return new SimpleRetryPolicy(3, retryableExceptions, true);
        // 3: 최대 재시도 횟수 (초기 시도 포함 총 3회)
        // true: 부모 예외 클래스도 매핑에 포함
    }

    /** 스킵 가능 예외 정책 */
    public static SkipPolicy createSkipPolicy(int skipLimit) {
        return (throwable, skipCount) -> {
            // skipLimit 초과 시 무조건 실패 (더 이상 스킵 불가)
            if (skipCount >= skipLimit) return false;

            // 데이터 오류 → 스킵 허용
            if (throwable instanceof IllegalArgumentException) return true;

            // 재고 부족 → 스킵 불허 (즉시 Job 실패, 운영자 개입 필요)
            if (throwable instanceof InsufficientStockException) return false;

            // 인프라 오류 → 스킵 불허 (retry 정책이 먼저 처리)
            if (throwable instanceof org.springframework.dao.TransientDataAccessException) return false;

            // 나머지 예상치 못한 오류 → 스킵 불허
            return false;
        };
    }
}
