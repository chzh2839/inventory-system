# 배치 오류 처리 전략

## 개요

배치 오류는 **3단계**로 처리됩니다.

```
아이템 처리 실패
  └─► [1단계] Retry      — 일시적 오류 → 최대 3회 자동 재시도
        └─ 소진 시
          └─► [2단계] Skip       — 데이터 오류 → 건너뛰고 ChunkErrorLog 기록
                └─ 비즈니스 규칙 위반 시
                  └─► [3단계] Rollback  — 청크 전체 롤백 → Job FAILED
```

---

## 1단계: Retry 설정

**상수값** (`StockBatchConfig.java:81`)

| 항목 | 값 |
|------|----|
| RETRY_LIMIT | 3 |
| SKIP_LIMIT | 100 |
| CHUNK_SIZE | 1000 |

**재시도 가능/불가 예외** (`BatchRetryPolicy.java:43`)

| 예외 | 재시도 |
|------|--------|
| `TransientDataAccessException` | O |
| `QueryTimeoutException` | O |
| `SocketTimeoutException` | O |
| `IllegalArgumentException` | X (데이터 오류) |
| `InsufficientStockException` | X (비즈니스 규칙 위반) |

Retry는 **같은 Job 실행 내에서 즉시** 자동으로 처리됩니다.
3회 모두 실패하면 Skip 또는 Rollback으로 넘어갑니다.

---

## 2단계: Skip

Skip 가능 여부는 `BatchRetryPolicy.createSkipPolicy()` (`BatchRetryPolicy.java:57`) 에서 결정합니다.

- Skip된 항목은 `SkipRecordListener` (`BatchItemListeners.java:185`) 가 **ChunkErrorLog**에 자동 기록
- `handling = SKIPPED`, `resolved = false` 상태로 저장됨

---

## 3단계: Rollback

- 비즈니스 규칙 위반 등 Skip 불가 예외 발생 시 청크 전체가 롤백됨
- `ChunkRollbackListener` (`BatchItemListeners.java:132`) 가 **ChunkErrorLog**에 기록 (`handling = ROLLBACK`)
- Job 상태가 **FAILED**로 전환됨

---

## Retry vs 수동 재처리 — 역할 구분

| 상황 | 처리 주체 | 자동 여부 |
|------|----------|---------|
| 일시적 오류 (DB 타임아웃 등) → retry 중 성공 | Retry | **자동** |
| 일시적 오류 → retry 3회 소진 → Skip | ChunkErrorLog 기록 후 **수동** 처리 | **수동** |
| 데이터 오류 → retry 없이 Skip | ChunkErrorLog 기록 후 **수동** 처리 | **수동** |
| 비즈니스 규칙 위반 → Rollback → Job FAILED | `restartFailedJob()` **수동** 호출 | **수동** |

> **핵심:** Retry는 "지금 이 순간 다시 해봐", 수동 재처리는 "retry로도 안 됐으니 사람이 판단해서 처리"

---

## 실패 재처리 방법

### Job 자체가 FAILED된 경우

`BatchJobService.restartFailedJob(executionId)` (`BatchJobService.java:84`) 를 API로 호출합니다.

- `saveState=true` 설정으로 마지막 커밋된 청크 이후 offset부터 이어서 처리
- 이미 커밋된 청크는 재처리하지 않음
- 재시작 가능 조건: `BatchStatus = FAILED` 또는 `STOPPED` (`ABANDONED` 불가)

```
실패 Job 목록 조회  →  restartFailedJob(executionId) 호출  →  이전 체크포인트부터 재개
getFailedJobs()          BatchJobService.java:84
```

### Skip된 항목이 있는 경우

`ChunkErrorLog`에서 미처리 항목을 조회하여 별도 처리합니다.

```
getUnresolvedErrors()  →  항목 확인 및 수동 처리  →  resolveErrorLog(id, note)
BatchJobService.java:181                              BatchJobService.java:186
```

---

## 관련 소스 위치

| 파일 | 역할 |
|------|------|
| `BatchRetryPolicy.java` | Retry/Skip 정책 정의 |
| `StockBatchConfig.java` | Step에 faultTolerant/retry/skip 적용 |
| `BatchItemListeners.java` | Retry·Skip·Rollback 이벤트 리스너 및 ChunkErrorLog 저장 |
| `ChunkErrorLog.java` | 실패 항목 DLQ 엔티티 (`resolved` 필드로 처리 여부 추적) |
| `BatchJobStatus.java` | Job 실행 이력 및 재시작 체인 추적 |
| `BatchJobService.java` | `restartFailedJob()`, `getUnresolvedErrors()`, `resolveErrorLog()` |
| `ChunkErrorLogRepository.java` | `findByResolvedFalse...()` — 미처리 오류 조회 |