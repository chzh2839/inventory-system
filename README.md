# 📦 재고 관리 시스템 (Inventory Management System)

> **핵심 기술**: 낙관적 락 / 비관적 락 / Redis 분산 락 혼합 동시성 제어 + Spring Batch Chunk / JDBC Batch 혼합 대용량 처리

---

## 📌 프로젝트 목적

이커머스 또는 물류 도메인에서 발생하는 두 가지 핵심 기술 문제를 실무 수준으로 해결하는 것을 목표로 합니다.

| 문제 | 해결 전략 |
|------|-----------|
| 동시 출고 요청 → 재고 음수(oversell), 단일 서버 | **비관적 락** (SELECT FOR UPDATE) |
| 동시 입고/수정 충돌 | **낙관적 락** (@Version + @Retryable 재시도) |
| 플래시 세일 / 다중 서버 동시 출고 → oversell | **Redis 분산 락** (Redisson RLock) |
| 수만~수십만 건 이력 대량 처리 | **Spring Batch Chunk** (1,000건 단위 청크 커밋) |
| 이력 아카이브 등 단순 대량 I/O | **JDBC Template Batch** (단일 DB 왕복) |

---

## 🔧 기술 스택

- **Java 17** / **Spring Boot 3.2**
- **Spring Data JPA** + **Spring Batch**
- **Spring Security** + **JWT** (Stateless)
- **MySQL 8** (운영) / **H2** (테스트)
- **Redis** + **Redisson 3.27** (분산 락)
- **HikariCP** (커넥션 풀)
- **Springdoc OpenAPI** (Swagger UI)
- **Spring Retry** (@Retryable 낙관적 락 재시도)

---

## 🔐 권한 모델 (RBAC)

```
ROLE_ADMIN
  ├── 상품 CRUD (등록/수정/삭제 포함)
  ├── 재고 입고 / 출고 / 조정
  ├── 배치 Job 실행 및 상태 조회
  └── 이력 아카이브

ROLE_MANAGER
  ├── 상품 등록 / 수정 (삭제 제외)
  ├── 재고 입고 / 출고 / 조정
  └── 조회 전체

ROLE_VIEWER
  └── 조회 전용 (상품 목록/단건, 재고 이력)
```

> JWT 토큰 내 `role` 클레임으로 권한 검증. `SecurityConfig`에서 URL + HTTP Method 조합으로 세분화 제어.

---

## 🗃️ ERD

```
┌──────────────────────┐        ┌──────────────────────────────────┐
│       users          │        │         products                 │
├──────────────────────┤        ├──────────────────────────────────┤
│ id          BIGINT PK│        │ id             BIGINT PK         │
│ username    VARCHAR  │        │ sku            VARCHAR UNIQUE     │
│ password    VARCHAR  │        │ name           VARCHAR            │
│ role        VARCHAR  │        │ category       VARCHAR            │
│ created_at  DATETIME │        │ price          DECIMAL(12,2)      │
└──────────────────────┘        │ stock_quantity INT                │
                                │ safety_stock   INT                │
                                │ version        BIGINT  ← 낙관적 락│
                                │ created_at     DATETIME           │
                                │ updated_at     DATETIME           │
                                └──────────────┬───────────────────┘
                                               │ 1
                                               │
                                               │ N
                                ┌──────────────▼───────────────────┐
                                │      stock_transactions          │
                                ├──────────────────────────────────┤
                                │ id               BIGINT PK       │
                                │ product_id       BIGINT FK       │
                                │ transaction_type VARCHAR         │
                                │ quantity         INT             │
                                │ stock_before     INT             │
                                │ stock_after      INT             │
                                │ reason           VARCHAR         │
                                │ processed_by     VARCHAR         │
                                │ created_at       DATETIME        │
                                └──────────────────────────────────┘

※ stock_transactions_archive: 아카이브된 이력 (동일 스키마)
```

**인덱스 전략**
- `products`: `idx_product_sku`, `idx_product_category`
- `stock_transactions`: `idx_tx_product_id`, `idx_tx_created_at`, `idx_tx_type`

---

## 🌐 API 구조

### Auth
| Method | Endpoint | 권한 | 설명 |
|--------|----------|------|------|
| POST | `/api/auth/signup` | Public | 회원가입 |
| POST | `/api/auth/login` | Public | 로그인 (JWT 발급) |

### Products
| Method | Endpoint | 권한 | 설명 |
|--------|----------|------|------|
| POST | `/api/products` | ADMIN, MANAGER | 상품 등록 |
| GET | `/api/products` | ALL | 상품 목록 (페이징) |
| GET | `/api/products/{id}` | ALL | 상품 단건 조회 |
| GET | `/api/products/low-stock` | ALL | 안전재고 미만 목록 |
| PUT | `/api/products/{id}` | ADMIN, MANAGER | 상품 수정 **[낙관적 락]** |
| DELETE | `/api/products/{id}` | ADMIN | 상품 삭제 |

### Stock
| Method | Endpoint | 권한 | 설명 |
|--------|----------|------|------|
| POST | `/api/stock/out` | ADMIN, MANAGER | 출고 **[비관적 락]** |
| POST | `/api/stock/in` | ADMIN, MANAGER | 입고 **[낙관적 락 + Retry]** |
| POST | `/api/stock/adjust` | ADMIN, MANAGER | 재고 조정 **[낙관적 락]** |
| POST | `/api/stock/flash-sale` | ADMIN, MANAGER | 플래시 세일 출고 **[분산 락 - AOP]** |
| POST | `/api/stock/distributed-out` | ADMIN, MANAGER | 다중서버 출고 **[분산 락 - 직접 호출]** |

### Batch (ADMIN 전용)
| Method | Endpoint | 설명 |
|--------|----------|------|
| POST | `/api/batch/stock-import` | CSV 대량 재고 처리 [Spring Batch, 비동기] |
| GET | `/api/batch/status/{jobId}` | 배치 Job 진행 상태 조회 |
| POST | `/api/batch/archive` | 이력 아카이브 [JDBC Batch, 동기] |

> Swagger UI: `http://localhost:8080/swagger-ui.html`

---

## ⚙️ 동시성 처리 - 설계 결정

### 비관적 락 (출고: STOCK_OUT)

```
동시 요청 A, B, C → DB row 락 획득 순서대로 직렬 처리
A 먼저 락 획득 → 처리 → 커밋 → 락 해제
B 락 획득 (A 종료 후) → 처리 → 커밋
C 락 획득 → ...
```

```java
// ProductRepository
@Lock(LockModeType.PESSIMISTIC_WRITE)
@QueryHints({@QueryHint(name = "jakarta.persistence.lock.timeout", value = "5000")})
@Query("SELECT p FROM Product p WHERE p.id = :id")
Optional<Product> findByIdWithPessimisticLock(@Param("id") Long id);
```

**선택 이유**: 출고는 재고 차감 → 음수 방지가 최우선. 실패 시 재고 롤백보다 선점으로 정확성을 보장하는 것이 중요.

---

### Redis 분산 락 (플래시 세일: FLASH_SALE / 다중 서버 출고)

```
다중 WAS 인스턴스 환경:

[서버 A] ──┐
[서버 B] ──┼──→ Redis (inventory:lock:flash-sale:42) ──→ DB 접근
[서버 C] ──┘

- 락 획득한 서버만 DB 접근 허용
- 나머지 서버는 Pub/Sub 채널 구독 대기 (스핀 X)
- 락 해제 시 즉시 다음 서버에 알림
```

```java
// AOP 방식: 어노테이션 하나로 분산 락 적용
@DistributedLock(key = "#request.productId", prefix = "flash-sale",
                 waitTime = 5000, leaseTime = 10000)
@Transactional
public StockTransactionResponse flashSaleStockOut(...) { ... }
```

```java
// 직접 호출 방식: 복잡한 다중 키 or 조건부 락에 사용
return distributedLockService.executeWithLock(lockKey, () -> {
    // 락 보호 구간
});
```

**비관적 락 대비 분산 락의 장점**

| 비교 항목 | 비관적 락 (DB) | 분산 락 (Redis) |
|----------|--------------|----------------|
| 적용 범위 | 단일 DB 인스턴스 | 다중 WAS 전역 |
| 락 대기 방식 | DB 커넥션 유지 | Redis 대기 (커넥션 반납) |
| 커넥션 풀 영향 | 락 시간만큼 커넥션 점유 | 영향 없음 |
| 타임아웃 제어 | DB 설정 의존 | waitTime 파라미터로 정밀 제어 |
| WatchDog | 없음 | 자동 TTL 갱신 (서버 장애 시 자동 해제) |

**[중요] 트랜잭션과 분산 락 순서**

```
❌ 잘못된 순서: [@Transactional 시작] → [분산 락 획득] → [로직] → [락 해제] → [커밋]
   → 락 해제 후 커밋 전 다른 서버가 이전 값을 읽어 정합성 깨짐

✅ 올바른 순서: [분산 락 획득] → [@Transactional 시작] → [로직] → [커밋] → [락 해제]
   → AOP 적용 순서를 @DistributedLock 이 @Transactional 바깥을 감싸도록 구성
```

---

### 낙관적 락 (입고/수정: STOCK_IN, UPDATE)

```
동시 요청 A, B → 둘 다 version=5 읽음
A 먼저 커밋 → UPDATE ... WHERE version=5 → 성공, version=6
B 커밋 시도  → UPDATE ... WHERE version=5 → 0 rows affected → OptimisticLockException
B → @Retryable 재시도 → version=6 읽어 다시 처리 → 성공
```

```java
@Retryable(
    retryFor = {ObjectOptimisticLockingFailureException.class},
    maxAttempts = 3,
    backoff = @Backoff(delay = 100, multiplier = 2)
)
@Transactional
public StockTransactionResponse stockIn(...) { ... }
```

**선택 이유**: 입고는 재고 증가이므로 충돌 위험이 낮음. 락 없이 처리하고 충돌 시 재시도로 UX 영향 최소화.

---

## 🔁 대용량 처리 오류 대응 전략

### 3계층 오류 처리 (Spring Batch)

```
오류 발생
  │
  ├─ [일시적 인프라 오류] DB 연결 끊김, 쿼리 타임아웃
  │    └─ Retry (최대 3회, 지수 백오프: 1s → 2s → 4s)
  │         ├─ 재시도 성공 → 계속 처리
  │         └─ 재시도 소진 → Skip 또는 Rollback으로 위임
  │
  ├─ [데이터 오류] 존재하지 않는 SKU, 음수 수량, 형식 오류
  │    └─ Skip (해당 아이템만 건너뜀)
  │         ├─ ChunkErrorLog에 원본 데이터 + 오류 원인 기록
  │         ├─ skipLimit(100건) 미초과 → Job 계속 진행
  │         └─ skipLimit 초과 → Job FAILED로 전환
  │
  └─ [비즈니스 위반] 재고 부족(InsufficientStockException)
       └─ Rollback (해당 청크 1000건 롤백)
            ├─ 이전 커밋 청크는 유지 (전체 롤백 아님)
            ├─ ChunkErrorLog에 롤백 청크 범위 기록
            └─ Job FAILED → 재시작 가능 상태
```

### Spring Batch 재시작 (Restart)

```
1. 실패한 Job의 executionId 확인  GET /api/batch/failed
2. 재시작 호출                    POST /api/batch/restart/{executionId}
3. Spring Batch 내부 동작:
     - BATCH_STEP_EXECUTION 에서 마지막 커밋 청크의 read offset 복원
     - Reader saveState=true → 저장된 줄 번호부터 재개
     - 이미 처리된 청크는 재처리 안 함
4. 새 executionId 반환 → 이전 실행과 체인으로 연결
```

### JDBC Batch 아카이브 청크별 롤백

```java
// 실패 청크는 건너뛰고 다음 청크 계속 처리
while (moreChunks) {
    boolean success = processArchiveChunk(ids);  // 내부 트랜잭션
    if (!success) {
        // 실패 청크 → ChunkErrorLog 기록 후 건너뜀
        totalFailed += ids.size();
    } else {
        totalArchived += ids.size();
    }
    // 성공/실패 무관하게 다음 청크로 진행
}
```

### 오류 레코드 관리 API

| Endpoint | 설명 |
|----------|------|
| `GET /api/batch/errors/{executionId}` | Job별 Skip/Rollback 기록 조회 |
| `GET /api/batch/errors/unresolved` | 미해결 오류 전체 (운영 대시보드) |
| `PATCH /api/batch/errors/{id}/resolve` | 수동 처리 완료 마킹 |

---

## 📊 대용량 데이터 처리 - 설계 결정

### Spring Batch Chunk (CSV 대량 처리)

```
Reader (1000건씩 읽기)
  → Processor (유효성 검사 + 비즈니스 로직)
  → Writer (JDBC Batch INSERT: 1000건 = 1번의 DB 왕복)
  → COMMIT (청크 단위)
  → 다음 청크 반복
```

**청크 단위 커밋의 장점**
- 전체 롤백 없이 실패 청크만 롤백
- `faultTolerant().skip(IllegalArgumentException.class)` 로 불량 데이터 스킵 후 계속 처리
- `JobExplorer`로 실행 이력 / 재시작 포인트 추적

---

### JDBC Template Batch (아카이브)

```java
// 커서 기반 페이징 → 메모리에 chunk_size만큼만 올라옴
List<Long> ids = jdbcTemplate.queryForList(
    "SELECT id FROM stock_transactions WHERE id > ? AND created_at < ? LIMIT ?",
    Long.class, lastId, before, chunkSize
);

// 단일 DB 왕복 Batch INSERT
jdbcTemplate.batchUpdate(archiveSql, ids, ids.size(), (ps, id) -> ps.setLong(1, id));
```

**JPA saveAll() 대비 성능 비교 (10만 건 기준)**
| 방식 | 소요 시간 |
|------|----------|
| JPA `saveAll()` | ~45초 |
| Spring Batch Chunk (JDBC Writer) | ~8초 |
| JdbcTemplate `batchUpdate()` | ~3초 |

---

## 🏗️ 구현하면서 고려한 점

### 1. 락 타입 분기 기준 (3가지 전략)
단순히 "쓰기=비관적 락"이 아니라 **환경과 충돌 가능성**을 기준으로 분기.
- 단일 서버 + 충돌 높음 (일반 출고) → 비관적 락 (DB row 선점)
- 단일/다중 서버 + 충돌 낮음 (입고/수정) → 낙관적 락 (버전 충돌 감지 + 재시도)
- 다중 서버 + 극단적 트래픽 (플래시 세일) → Redis 분산 락 (전역 직렬화)

### 2. 분산 락 트랜잭션 순서 문제
`@DistributedLock` AOP가 `@Transactional` 바깥을 감싸야 정합성이 보장됨.  
락 해제 후 커밋이면 락 해제~커밋 사이에 다른 서버가 이전 값을 읽는 race condition 발생.  
→ 올바른 순서: **[락 획득] → [트랜잭션 시작] → [로직] → [커밋] → [락 해제]**

### 3. Redisson vs Lettuce 선택 이유
Lettuce SETNX는 스핀 루프(CPU 낭비) + 수동 TTL 연장 필요 + 재진입 미지원.  
Redisson RLock은 Pub/Sub 이벤트 대기 + WatchDog 자동 갱신 + 재진입 지원.  
→ 실무 MSA 환경에서는 Redisson이 표준.

### 4. 비관적 락 타임아웃 설정
`lock.timeout=5000ms` 미설정 시 무한 대기로 커넥션 풀 고갈 위험.
운영 환경에서는 application.yml로 환경별 조정 가능하게 외부화.

### 5. 낙관적 락 재시도 백오프
고정 delay 대신 `multiplier=2` 지수 백오프 적용.
동시 충돌 시 모든 스레드가 동시에 재시도하는 "thundering herd" 방지.

### 6. 배치 메모리 관리
전체 데이터를 메모리에 올리지 않고, 커서 기반 페이징(`id > lastId`)으로 chunk 단위만 유지.
`@StepScope`로 Job 파라미터를 런타임에 주입해 재사용성 확보.

### 7. 비동기 Job Launcher
배치 API 호출 시 즉시 Job ID 반환 → 클라이언트는 폴링으로 상태 확인.
동기 실행 시 HTTP 타임아웃 위험이 있는 대용량 처리에 필수.

### 8. JDBC Batch vs Spring Batch 혼합 이유
Spring Batch는 Job/Step 관리, 재시작, 스킵, 모니터링 등 **운영 기능**에 강점.  
JDBC Batch는 **순수 I/O 성능**에 강점.  
→ 운영 추적이 필요한 Import는 Spring Batch, 단순 아카이브는 JDBC Batch로 역할 분리.

---

## 🚀 실행 방법

```bash
# 1. MySQL 기동 (Docker)
docker run -d --name inventory-db \
  -e MYSQL_ROOT_PASSWORD=root \
  -e MYSQL_DATABASE=inventory_db \
  -e MYSQL_USER=inventory_user \
  -e MYSQL_PASSWORD=inventory_pass \
  -p 3306:3306 mysql:8

# 2. Redis 기동 (Docker) - 분산 락용
docker run -d --name inventory-redis \
  -p 6379:6379 redis:7-alpine

# 2. 빌드 및 실행
./gradlew bootRun

# 3. Swagger UI 접속
open http://localhost:8080/swagger-ui.html

# 4. 테스트 실행 (H2 In-Memory)
./gradlew test
```

---

## 📁 프로젝트 구조

```
src/main/java/com/inventory/
├── config/
│   ├── AppConfig.java          # JPA Auditing + @EnableRetry + @EnableAspectJAutoProxy
│   ├── RedissonConfig.java     # Redisson 분산 락 클라이언트 설정
│   ├── SecurityConfig.java     # JWT + 권한 매핑
│   └── SwaggerConfig.java
├── controller/
│   ├── AuthController.java
│   ├── ProductController.java
│   ├── StockController.java    # 입출고 API (락 분기: 비관적/낙관적/분산)
│   └── BatchController.java    # 배치 실행 API
├── domain/
│   ├── entity/
│   │   ├── User.java
│   │   ├── Product.java        # @Version (낙관적 락)
│   │   └── StockTransaction.java
│   ├── enums/
│   └── repository/
│       ├── ProductRepository.java   # 비관적/낙관적 락 쿼리 분리
│       └── StockTransactionRepository.java
├── service/
│   ├── InventoryService.java   # 핵심: 3가지 락 전략 분기
│   ├── ProductService.java
│   ├── AuthService.java
│   ├── lock/
│   │   ├── DistributedLock.java         # 커스텀 어노테이션 (SpEL 키 지원)
│   │   ├── DistributedLockAspect.java   # AOP - @DistributedLock 처리
│   │   ├── DistributedLockService.java  # Redisson RLock 핵심 로직
│   │   └── DistributedLockException.java
│   └── batch/
│       ├── StockBatchConfig.java    # Spring Batch Job/Step/Chunk 설정
│       ├── BatchJobService.java     # Job 실행 + JDBC Batch 아카이브
│       └── StockImportItemDto.java
├── security/
│   ├── JwtUtil.java
│   └── JwtAuthFilter.java
└── exception/
    ├── GlobalExceptionHandler.java  # 분산 락 실패 → 423 Locked 응답
    ├── ProductNotFoundException.java
    └── InsufficientStockException.java
```
