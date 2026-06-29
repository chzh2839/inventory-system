# 재고 관리 시스템 (Inventory Management System)

> 낙관적 락 / 비관적 락 / Redis 분산 락 혼합 동시성 제어 + Spring Batch / JDBC Batch 혼합 대용량 처리

---

## 목차

1. [프로젝트 목표](#1-프로젝트-목표)
2. [기술 스택](#2-기술-스택)
3. [기술적 선택](#3-기술적-선택)
   - [동시성 전략 분기 기준](#동시성-전략-분기-기준)
   - [비관적 락 (출고)](#비관적-락-출고-stock_out)
   - [낙관적 락 (입고/수정)](#낙관적-락-입고수정-stock_in--update)
   - [Redis 분산 락 (플래시 세일)](#redis-분산-락-플래시-세일--다중-서버)
4. [락 전략 성능 벤치마크](#4-락-전략-성능-벤치마크)
5. [대용량 처리 설계](#5-대용량-처리-설계)
   - [3계층 오류 처리](#3계층-오류-처리-spring-batch)
   - [Spring Batch / JDBC Batch 혼합](#spring-batch--jdbc-batch-혼합)
6. [트러블슈팅](#6-트러블슈팅)
7. [ERD](#7-erd)
8. [API 구조](#8-api-구조)
9. [권한 모델 (RBAC)](#9-권한-모델-rbac)
10. [실행 방법](#10-실행-방법)
11. [프로젝트 구조](#11-프로젝트-구조)

---

## 1. 프로젝트 목표

재고 시스템에서 반복적으로 나오는 두 가지 문제를 직접 구현해보고 싶었다.

하나는 **동시 요청으로 인한 oversell**이다. 출고 요청이 동시에 들어오면 재고가 음수가 될 수 있는데, 단순히 락을 걸면 끝이 아니다. 단일 서버냐 다중 서버냐, 트래픽이 얼마나 몰리냐에 따라 적합한 전략이 다르다. 그래서 세 가지 락 전략을 각 케이스에 맞게 적용하고, 실제로 벤치마크로 수치를 확인했다.

다른 하나는 **대용량 이력 처리**다. CSV 일괄 등록이나 이력 아카이브 같은 작업은 중간에 실패했을 때 처음부터 다시 돌리면 안 된다. 실패한 지점부터 재시작할 수 있어야 하고, 잘못된 데이터 한 건 때문에 전체가 롤백되는 것도 막아야 한다.

| 문제 | 해결 방법 |
|------|-----------|
| 동시 출고 → oversell (단일 서버) | **비관적 락** (SELECT FOR UPDATE) |
| 동시 입고/수정 충돌 | **낙관적 락** (@Version + @Retryable) |
| 플래시 세일 / 다중 서버 동시 출고 | **Redis 분산 락** (Redisson RLock) |
| 수만~수십만 건 CSV 대량 등록 | **Spring Batch Chunk** (1,000건 단위 청크 커밋) |
| 이력 아카이브 등 단순 대량 I/O | **JDBC Template Batch** (단일 DB 왕복) |

---

## 2. 기술 스택

- **Java 17** / **Spring Boot 3.2**
- **Spring Data JPA** + **Spring Batch**
- **Spring Security** + **JWT** (Stateless)
- **MySQL 8** (운영) / **H2** (테스트)
- **Redis** + **Redisson 3.27** (분산 락)
- **HikariCP** (커넥션 풀)
- **Springdoc OpenAPI** (Swagger UI)
- **Spring Retry** (@Retryable 낙관적 락 재시도)

---

## 3. 기술적 선택

### 동시성 전략 분기 기준

"쓰기는 무조건 비관적 락"이 아니라, 환경과 충돌 빈도에 따라 전략을 나눴다.

| 기준 | 단일 서버 + 충돌 높음 | 단일/다중 서버 + 충돌 낮음 | 다중 서버 + 극단 트래픽 |
|------|----------------------|--------------------------|----------------------|
| 전략 | 비관적 락 | 낙관적 락 | Redis 분산 락 |
| 대표 케이스 | 일반 출고 | 입고 / 상품 수정 | 플래시 세일 |

---

### 비관적 락 (출고: STOCK_OUT)

```
동시 요청 A, B, C → DB row 락 획득 순서대로 직렬 처리
A 먼저 락 획득 → 처리 → 커밋 → 락 해제
B 락 획득 (A 종료 후) → 처리 → 커밋
C 락 획득 → ...
```

```java
@Lock(LockModeType.PESSIMISTIC_WRITE)
@QueryHints({@QueryHint(name = "jakarta.persistence.lock.timeout", value = "5000")})
@Query("SELECT p FROM Product p WHERE p.id = :id")
Optional<Product> findByIdWithPessimisticLock(@Param("id") Long id);
```

출고는 재고 차감이라 음수 방지가 최우선이다. 충돌 후 롤백하고 재시도하는 것보다 처음부터 선점해서 순서대로 처리하는 쪽이 맞다. 타임아웃(5,000ms)은 필수인데, 안 걸면 커넥션 풀이 고갈된다(→ [트러블슈팅 #3](#3-비관적-락-타임아웃-미설정--커넥션-풀-고갈)).

---

### 낙관적 락 (입고/수정: STOCK_IN / UPDATE)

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

입고는 재고가 늘어나는 방향이라 충돌이 상대적으로 드물다. DB 락 없이 처리하고, 충돌 나면 재시도하는 방식이 성능상 유리하다. `multiplier=2` 지수 백오프를 쓴 이유는 고정 딜레이로 하면 재시도하는 스레드들이 또 동시에 충돌하는 문제가 생기기 때문이다(→ [트러블슈팅 #4](#4-낙관적-락-재시도-thundering-herd)).

---

### Redis 분산 락 (플래시 세일 / 다중 서버)

```
다중 WAS 인스턴스 환경:

[서버 A] ──┐
[서버 B] ──┼──→ Redis (inventory:lock:flash-sale:42) ──→ DB 접근
[서버 C] ──┘

- 락 획득한 서버만 DB 접근 허용
- 나머지 서버는 Pub/Sub 채널 구독 대기 (스핀 없음)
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
// 직접 호출 방식: 복잡한 다중 키 / 조건부 락에 사용
return distributedLockService.executeWithLock(lockKey, () -> {
    // 락 보호 구간
});
```

비관적 락은 다중 서버 환경에서 쓸 수 없고, DB 커넥션을 락 대기 시간 내내 잡고 있어서 트래픽이 몰리면 커넥션 풀이 먼저 막힌다. 분산 락은 Redis에서 대기하다가 락을 잡을 때만 커넥션을 꺼내 쓴다.

| 비교 항목 | 비관적 락 (DB) | 분산 락 (Redis) |
|----------|:------------:|:--------------:|
| 적용 범위 | 단일 DB 인스턴스 | 다중 WAS 전역 |
| 대기 중 커넥션 | 계속 점유 | 반납 후 대기 |
| 타임아웃 제어 | DB 설정 의존 | waitTime 파라미터 |
| 서버 장애 대응 | 없음 | WatchDog 자동 TTL 갱신 |

**트랜잭션과 락 순서가 중요하다**

```
❌ [@Transactional 시작] → [분산 락 획득] → [로직] → [락 해제] → [커밋]
   락 풀리고 커밋 전 사이, 다른 서버가 이전 값을 읽어버린다

✅ [분산 락 획득] → [@Transactional 시작] → [로직] → [커밋] → [락 해제]
   @DistributedLock AOP가 @Transactional 바깥을 감싸도록 순서를 제어한다
```

→ 자세한 내용은 [트러블슈팅 #1](#1-분산-락--transactional-순서-문제)

---

## 4. 락 전략 성능 벤치마크

어떤 락이 어떤 상황에 맞는지 직접 측정해서 확인했다. H2 인메모리 DB, HikariCP pool=30, 스레드당 10회 작업, JVM 워밍업 포함 조건이다.

**100 스레드 동시 실행 결과**

| 전략 | 처리량 (ops/sec) | P99 (ms) | ErrRate |
|------|:---------------:|:--------:|:-------:|
| 비관적 락 | 256 | 2,270 | 0% |
| 낙관적 락 | **371** | 620 | **30.1%** |
| 분산 락 | 190 | **1,036** | 0% |

낙관적 락은 처리량은 제일 높은데 100 스레드에서 에러율이 30%를 넘는다. 재시도 3번으로는 감당이 안 된다는 뜻이라 고부하 출고엔 맞지 않는다.

비관적 락은 에러는 없지만 P99가 2,270ms까지 올라간다. 대기 스레드들이 커넥션을 잡고 있어서 생기는 문제다.

분산 락은 에러 없이 P99 1,036ms로 비관적 락보다 꼬리 지연이 절반 수준이다. 대기 중에 커넥션을 반납하기 때문에 풀에 여유가 생기는 효과다.

> 10/50 스레드 구간별 추이, 전략별 특성 상세 분석, 선착순 이벤트처럼 수만 TPS가 몰릴 때는 분산 락도 한계가 있어서 Redis 원자 카운터 + 메시지 큐로 전환해야 하는 이유까지 정리해뒀다.
> **[docs/lock-performance-analysis.md](docs/lock-performance-analysis.md)**

---

## 5. 대용량 처리 설계

### 3계층 오류 처리 (Spring Batch)

잘못된 데이터 한 건 때문에 10만 건 작업이 전부 롤백되면 안 된다. 오류 종류에 따라 대응을 다르게 가져갔다.

```
오류 발생
  │
  ├─ [일시적 인프라 오류] DB 연결 끊김, 쿼리 타임아웃
  │    └─ Retry (최대 3회, 지수 백오프: 1s → 2s → 4s)
  │         ├─ 재시도 성공 → 계속 처리
  │         └─ 재시도 소진 → Skip 또는 Rollback으로 위임
  │
  ├─ [데이터 오류] 없는 SKU, 음수 수량, 형식 오류
  │    └─ Skip (해당 아이템만 건너뜀)
  │         ├─ ChunkErrorLog에 원본 데이터 + 오류 원인 기록 (DLQ)
  │         ├─ skipLimit(100건) 미초과 → Job 계속 진행
  │         └─ skipLimit 초과 → Job FAILED 전환
  │
  └─ [비즈니스 위반] 재고 부족 (InsufficientStockException)
       └─ Rollback (해당 청크 1,000건만 롤백)
            ├─ 이전에 커밋된 청크는 그대로 유지
            ├─ ChunkErrorLog에 롤백 청크 범위 기록
            └─ Job FAILED → 재시작 가능 상태
```

**재시작 (Restart)**

실패한 지점부터 이어서 돌릴 수 있다. Spring Batch가 마지막으로 커밋된 청크 위치를 저장해두기 때문에 이미 처리된 청크는 재처리하지 않는다.

```
1. 실패한 Job의 executionId 확인  GET /api/batch/failed
2. 재시작 호출                    POST /api/batch/restart/{executionId}
3. BATCH_STEP_EXECUTION에서 마지막 커밋 청크 offset 복원 → 저장된 줄 번호부터 재개
4. 새 executionId 반환 → 이전 실행과 체인으로 연결
```

**오류 레코드 관리 API**

| Endpoint | 설명 |
|----------|------|
| `GET /api/batch/errors/{executionId}` | Job별 Skip/Rollback 기록 조회 |
| `GET /api/batch/errors/unresolved` | 미해결 오류 전체 (운영 대시보드) |
| `PATCH /api/batch/errors/{id}/resolve` | 수동 처리 완료 마킹 |

---

### Spring Batch / JDBC Batch 혼합

CSV 대량 등록은 Spring Batch를 쓴다. Job 관리, 재시작, Skip/Retry, 모니터링 같은 운영 기능이 필요해서다.

이력 아카이브는 JDBC Batch로 처리한다. 단순 INSERT 작업이라 Spring Batch의 오버헤드가 필요 없고, 성능이 더 중요하다.

```java
// 커서 기반 페이징 → 메모리에 청크 크기만큼만 올라옴
List<Long> ids = jdbcTemplate.queryForList(
    "SELECT id FROM stock_transactions WHERE id > ? AND created_at < ? LIMIT ?",
    Long.class, lastId, before, chunkSize
);

// 단일 DB 왕복 Batch INSERT
jdbcTemplate.batchUpdate(archiveSql, ids, ids.size(), (ps, id) -> ps.setLong(1, id));
```

**10만 건 기준 성능 비교**

| 방식 | 소요 시간 |
|------|:--------:|
| JPA `saveAll()` | ~45초 |
| Spring Batch Chunk (JDBC Writer) | ~8초 |
| JdbcTemplate `batchUpdate()` | ~3초 |

실패한 청크는 건너뛰고 다음 청크로 넘어간다.

```java
while (moreChunks) {
    boolean success = processArchiveChunk(ids);
    if (!success) {
        totalFailed += ids.size();
    } else {
        totalArchived += ids.size();
    }
}
```

---

## 6. 트러블슈팅

---

### 1. 분산 락 + @Transactional 순서 문제

처음에 `@Transactional` 메서드 안에서 분산 락을 잡았더니 race condition이 생겼다. 락은 해제됐는데 커밋이 아직 안 끝난 짧은 순간에 다른 서버가 이전 값을 읽는 문제였다.

AOP가 동작하는 순서 때문이다. `@Transactional`이 더 바깥을 감싸고 있으면 락이 먼저 풀리고 커밋은 나중에 된다.

```
❌ [트랜잭션 시작] → [락 획득] → [로직] → [락 해제] → [커밋]
✅ [락 획득] → [트랜잭션 시작] → [로직] → [커밋] → [락 해제]
```

`@Order`로 `@DistributedLock` AOP가 `@Transactional`보다 바깥을 감싸도록 순서를 제어해서 해결했다.

---

### 2. Lettuce 대신 Redisson을 쓴 이유

Spring Data Redis에 기본으로 포함된 Lettuce로도 SETNX를 써서 분산 락을 구현할 수 있다. 다만 이론상으로도 직접 구현했을 때 감당해야 할 부분이 너무 많다.

락 획득에 실패하면 스핀 루프로 계속 폴링해야 해서 CPU를 낭비한다. TTL 만료 전에 작업이 끝나지 않으면 수동으로 갱신해줘야 하고, 서버가 락을 잡은 채 죽으면 TTL이 만료될 때까지 다른 서버가 못 들어온다. 재진입도 안 된다.

Redisson은 이 문제들을 이미 해결해둔 라이브러리다. 락 해제 이벤트를 Pub/Sub으로 받아서 대기하니까 스핀이 없고, WatchDog이 TTL을 자동으로 갱신해주며, 서버가 죽으면 WatchDog도 같이 죽어서 TTL이 자연스럽게 만료된다. 재진입도 지원한다.

---

### 3. 비관적 락 타임아웃 미설정 → 커넥션 풀 고갈

타임아웃을 안 걸었더니 부하 테스트에서 커넥션 풀이 바닥났다. `SELECT FOR UPDATE`로 대기 중인 스레드들이 커넥션을 계속 잡고 있으니까 새 요청이 들어와도 커넥션을 못 가져가는 상황이었다.

```java
@QueryHints({@QueryHint(name = "jakarta.persistence.lock.timeout", value = "5000")})
```

5초 타임아웃을 걸고 `application.yml`에 환경별로 조정할 수 있게 외부화했다.

---

### 4. 낙관적 락 재시도 Thundering Herd

재시도 딜레이를 100ms 고정으로 했더니 100개 스레드가 동시에 충돌한 뒤 100ms 후에 또 동시에 재시도해서 또 충돌하는 패턴이 반복됐다.

```java
@Backoff(delay = 100, multiplier = 2)  // 100ms → 200ms → 400ms
```

지수 백오프로 바꾸니까 재시도 타이밍이 분산돼서 재충돌이 줄었다.

---

### 5. 배치 Out Of Memory

아카이브 대상 ID를 한 번에 다 가져와서 List에 담았더니 10만 건에서 힙이 터졌다.

```java
// 이렇게 하면 10만 건이 한 번에 메모리에 올라옴
List<Long> allIds = jdbcTemplate.queryForList("SELECT id FROM ...", Long.class);
```

`id > lastId` 커서 방식으로 청크 크기만큼만 가져오도록 바꿨다. `@StepScope`로 Job 파라미터를 런타임에 주입해서 Job마다 다른 기준 날짜를 쓸 수 있게 했다.

```java
List<Long> ids = jdbcTemplate.queryForList(
    "SELECT id FROM stock_transactions WHERE id > ? LIMIT ?",
    Long.class, lastId, chunkSize
);
```

---

### 6. CSV Import HTTP 타임아웃

10만 건 처리를 동기로 응답하려 했더니 클라이언트가 30초 넘게 기다리다가 타임아웃으로 연결을 끊는데, 서버에서는 배치가 계속 돌아가는 상태가 됐다.

`AsyncJobLauncher`로 바꿔서 요청이 들어오면 Job ID만 바로 반환하고, 클라이언트는 `GET /api/batch/status/{jobId}`로 폴링해서 완료를 확인하도록 했다.

---

## 7. ERD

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

**stock_transactions 테이블**

입고, 출고, 재고 조정이 발생할 때마다 한 행씩 쌓이는 이력 테이블.
`stock_before`, `stock_after`로 처리 전후 재고 스냅샷을 남기고, `processed_by`로 누가 처리했는지 추적.
재고가 왜 지금 이 숫자인지 역추적하는 감사 로그 역할.

데이터가 쌓이면 `POST /api/batch/archive`로 `stock_transactions_archive`에 옮긴다. 스키마가 동일해서 아카이브 후에도 이력 조회는 그대로 된다.

**인덱스**
- `products`: `idx_product_sku`, `idx_product_category`
- `stock_transactions`: `idx_tx_product_id`, `idx_tx_created_at`, `idx_tx_type`

---

## 8. API 구조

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
| POST | `/api/batch/stock-import` | CSV 대량 재고 처리 (Spring Batch, 비동기) |
| GET | `/api/batch/status/{jobId}` | 배치 Job 진행 상태 조회 |
| POST | `/api/batch/archive` | 이력 아카이브 (JDBC Batch, 동기) |

> Swagger UI: `http://localhost:8080/swagger-ui.html`

---

## 9. 권한 모델 (RBAC)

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

JWT 토큰 내 `role` 클레임으로 권한을 검증하고, `SecurityConfig`에서 URL + HTTP Method 조합으로 세분화했다.

---

## 10. 실행 방법

```bash
# MySQL (Docker)
docker run -d --name inventory-db \
  -e MYSQL_ROOT_PASSWORD=root \
  -e MYSQL_DATABASE=inventory_db \
  -e MYSQL_USER=inventory_user \
  -e MYSQL_PASSWORD=inventory_pass \
  -p 3306:3306 mysql:8

# Redis (Docker) - 분산 락용
docker run -d --name inventory-redis \
  -p 6379:6379 redis:7-alpine

# 실행
./gradlew bootRun

# Swagger UI
open http://localhost:8080/swagger-ui.html

# 테스트 (H2 In-Memory)
./gradlew test

# 락 전략 성능 벤치마크 (Redis 필요)
./gradlew benchmark
```

---

## 11. 프로젝트 구조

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
│       ├── ProductRepository.java        # 비관적/낙관적 락 쿼리 분리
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
