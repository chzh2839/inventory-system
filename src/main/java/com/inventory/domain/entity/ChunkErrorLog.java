package com.inventory.domain.entity;

import jakarta.persistence.*;
import lombok.*;
import org.springframework.data.annotation.CreatedDate;
import org.springframework.data.jpa.domain.support.AuditingEntityListener;

import java.time.LocalDateTime;

/**
 * 청크 오류 로그 (Dead Letter Queue 역할)
 *
 * [설계 의도]
 * 배치 처리 중 Skip된 데이터나 Retry 초과로 실패한 데이터를
 * 버리지 않고 별도 테이블에 기록.
 *
 * 운영 활용:
 *  1. 실패 원인 분석 (어떤 SKU, 어떤 오류인지)
 *  2. 수동 재처리 (오류 수정 후 해당 레코드만 재투입)
 *  3. 비즈니스 알림 (재고 부족으로 처리 불가 건 담당자 통보)
 */
@Entity
@Table(name = "chunk_error_logs", indexes = {
        @Index(name = "idx_chunk_err_execution_id", columnList = "jobExecutionId"),
        @Index(name = "idx_chunk_err_created_at", columnList = "createdAt"),
        @Index(name = "idx_chunk_err_resolved", columnList = "resolved")
})
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
@EntityListeners(AuditingEntityListener.class)
public class ChunkErrorLog {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    private Long jobExecutionId;
    private String stepName;

    @Column(length = 50)
    private String sku;                  // 오류 발생 상품 SKU

    @Column(columnDefinition = "TEXT")
    private String rawData;              // 원본 CSV 라인 (재처리 시 활용)

    @Column(length = 100)
    private String errorType;            // 예외 클래스명 (단순 분류용)

    @Column(columnDefinition = "TEXT")
    private String errorMessage;

    @Enumerated(EnumType.STRING)
    @Column(length = 20)
    private ErrorHandling handling;      // skip됐는지 retry초과인지

    private boolean resolved = false;    // 수동 처리 완료 여부
    private String resolvedNote;         // 처리 메모

    @CreatedDate
    @Column(updatable = false)
    private LocalDateTime createdAt;

    public enum ErrorHandling {
        SKIPPED,        // skipLimit 내에서 스킵 처리됨
        RETRY_EXHAUSTED, // retry 횟수 초과로 최종 실패
        ROLLBACK         // 청크 롤백으로 인한 미처리
    }

    @Builder
    public ChunkErrorLog(Long jobExecutionId, String stepName, String sku,
                         String rawData, String errorType, String errorMessage,
                         ErrorHandling handling) {
        this.jobExecutionId = jobExecutionId;
        this.stepName = stepName;
        this.sku = sku;
        this.rawData = rawData;
        this.errorType = errorType;
        this.errorMessage = errorMessage != null && errorMessage.length() > 2000
                ? errorMessage.substring(0, 2000) : errorMessage;
        this.handling = handling;
    }

    public void markResolved(String note) {
        this.resolved = true;
        this.resolvedNote = note;
    }
}
