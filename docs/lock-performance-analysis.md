# 락 전략 성능 비교 분석

## 개요

재고 관리 시스템에 구현된 3가지 동시성 전략(비관적 락, 낙관적 락, 분산 락)의 실제 성능을 벤치마크로 측정하고 비교 분석한 결과를 정리한다.

---

## 1. 테스트 환경

| 항목 | 내용 |
|------|------|
| 프레임워크 | Spring Boot 3.3.5 / Java 17 |
| DB | H2 인메모리 (`MODE=MySQL`) |
| Redis | localhost:6379 (Redisson 3.27.2) |
| 커넥션 풀 | HikariCP `maximum-pool-size=30` |
| 동시성 수준 | 10 / 50 / 100 스레드 |
| 스레드당 작업 | 10회 |
| 워밍업 | 5스레드 × 5회 (JVM JIT·커넥션 풀 안정화) |

### 실행 방법

```bash
# 기존 정확성 테스트 (Redis 불필요)
./gradlew test

# 성능 벤치마크 (Redis 필요)
./gradlew benchmark
```

> `benchmark` Gradle 태스크는 `@Tag("benchmark")`로 분리되어 일반 CI 테스트에서는 제외된다.

---

## 2. 3가지 락 전략

### 비관적 락 (Pessimistic Lock)

```java
// ProductRepository.java
@Lock(LockModeType.PESSIMISTIC_WRITE)
@QueryHints({@QueryHint(name = "jakarta.persistence.lock.timeout", value = "5000")})
@Query("SELECT p FROM Product p WHERE p.id = :id")
Optional<Product> findByIdWithPessimisticLock(@Param("id") Long id);
```

- DB 수준에서 `SELECT FOR UPDATE`로 행 잠금
- 다른 트랜잭션은 락이 해제될 때까지 대기
- 대기 중에도 **DB 커넥션을 점유**

### 낙관적 락 (Optimistic Lock)

```java
// Product.java
@Version
private Long version;

// InventoryService.java
@Retryable(
    retryFor = {ObjectOptimisticLockingFailureException.class},
    maxAttempts = 3,
    backoff = @Backoff(delay = 100, multiplier = 2)
)
@Transactional
public StockTransactionResponse stockIn(StockRequest.Adjust request, String processedBy) { ... }
```

- DB 락 없이 `@Version` 필드로 충돌 감지
- `UPDATE WHERE version = ?` 실패 시 `@Retryable`로 최대 3회 재시도 (100ms → 200ms 간격)

### 분산 락 (Distributed Lock)

```java
// InventoryService.java
public StockTransactionResponse distributedStockOut(StockRequest.Adjust request, String processedBy) {
    String lockKey = distributedLockService.productLockKey("stock-out", request.getProductId());

    return distributedLockService.executeWithLock(lockKey, () ->
        new TransactionTemplate(transactionManager).execute(status -> {
            // 락 획득 후 트랜잭션 시작 → 커밋 후 락 해제
            ...
        })
    );
}
```

- Redis Pub/Sub 기반 대기 (CPU 스핀 없음)
- WatchDog으로 TTL 자동 갱신 → 데드락 방지
- 대기 중 **DB 커넥션 미보유** → 커넥션 풀 보존

---

## 3. 벤치마크 결과

```
Strategy       | Threads | Ops/sec  |  Avg(ms) |  P95(ms) |  P99(ms) | ErrRate
Pessimistic    |      10 |    121.8 |    63.79 |   339.80 |   451.57 |   0.0%
Pessimistic    |      50 |    151.7 |   269.29 |  1025.58 |  1526.81 |   0.0%
Pessimistic    |     100 |    256.1 |   289.04 |  1192.02 |  2270.01 |   0.0%
Optimistic     |      10 |    170.9 |    28.65 |   154.26 |   346.19 |   1.0%
Optimistic     |      50 |    232.2 |   127.95 |   423.08 |   528.17 |  23.0%
Optimistic     |     100 |    371.2 |   189.13 |   533.80 |   619.72 |  30.1%
Distributed    |      10 |    170.6 |    49.75 |   113.54 |   155.25 |   0.0%
Distributed    |      50 |    248.3 |   170.00 |   476.96 |   724.06 |   0.0%
Distributed    |     100 |    190.3 |   297.46 |   669.86 |  1036.41 |   0.0%
```

---

## 4. 전략별 특성 분석

### 비관적 락

- **ErrRate 0%**: `SELECT FOR UPDATE`는 락이 풀릴 때까지 대기하므로 에러가 없다.
- **P99 폭등**: 큐 직렬화 구조의 필연적 결과다. 100스레드 기준 99번째 스레드는 앞의 99개가 끝날 때까지 **DB 커넥션을 점유한 채** 대기한다. 커넥션 풀(30개)이 있어도 대기 스레드들이 점유하므로 실질적 병목이 된다.
- **H2 환경에서 처리량이 증가하는 이유**: 락을 잡지 않는 구간(트랜잭션 시작·커밋 오버헤드)이 병렬 실행된다. 실제 MySQL InnoDB에서는 디스크 I/O와 네트워크 왕복 때문에 스레드 증가 시 처리량이 감소하는 방향으로 뒤집힌다.

### 낙관적 락

- **처리량 최고**: DB 락 없이 병렬 실행 → 실패(에러)조차 빠르게 결정되어 다음 스레드가 즉시 진입한다.
- **ErrRate 급증 (1% → 23% → 30%)**: 충돌 구조 때문이다. 100스레드가 동시에 `Product(version=N)`을 읽으면 `UPDATE WHERE version=N`은 단 1개만 성공한다. 나머지는 재시도(3회, 100ms 간격)하지만 경쟁이 심할수록 재시도도 실패한다.
- **P99가 낮은 이유**: 큐 대기가 없고, 실패는 즉시 에러로 결정되어 꼬리 지연이 짧다.

### 분산 락

- **ErrRate 0%** (수정 후): Redis Pub/Sub 큐에서 대기 후 순서대로 처리.
- **P99가 비관적보다 낮은 이유**: 대기 중 DB 커넥션을 보유하지 않는다. 비관적 락은 커넥션을 잡은 채 대기하므로 커넥션 풀이 병목이 되는 반면, 분산 락은 커넥션이 실제 DB 작업 순간에만 사용되어 풀 여유가 더 크다.
- **100스레드에서 처리량 감소**: Redis 락 획득 경쟁이 심화되어 Pub/Sub 오버헤드가 누적된다.

### 종합 비교

| 전략 | 처리량 | 안정성 | P99 꼬리지연 | 적합 환경 |
|------|:------:|:------:|:-----------:|---------|
| 비관적 | 중간 | ★★★ (ErrRate 0%) | 나쁨 | 단일 서버, 커넥션 풀 여유, 실패 절대 불가 업무 |
| 낙관적 | ★★★ | 낮음 (최대 30%) | 좋음 | 충돌이 드문 저동시성, 실패 시 재시도 가능 업무 |
| 분산 | 좋음 | ★★★ (ErrRate 0%) | ★★★ | MSA 다중 서버, 고부하 커넥션 풀 최적화 필요 시 |

---

## 5. 그렇다면 일시적으로 사용량이 몰리는 선착순 이벤트 케이스 같은 경우엔 분산 락을 써야 하는가?

### 분산 락의 한계

3가지 중에서는 분산 락이 가장 적합하다. 비관적 락과 비교하면:

```
비관적 락: 유저 → [DB 커넥션 점유한 채 대기] → 차감 → 커밋
분산 락:  유저 → [Redis Pub/Sub 대기, DB 커넥션 없음] → 커넥션 획득 → 차감 → 커밋
```

10,000명이 동시에 접속하면 비관적 락은 10,000개의 DB 커넥션이 대기 상태로 묶여 커넥션 풀이 즉시 고갈된다. 분산 락은 실제 DB 작업 시에만 커넥션을 꺼내 쓴다.

그러나 분산 락도 **Redis 앞에 수만 명을 줄 세우는 구조**다. Pub/Sub 큐가 매우 깊어지면 마지막 사용자의 대기 시간이 수십 초에 달한다.

### 대규모 선착순 이벤트: 2단계 패턴

```
[1단계] Redis 원자 카운터 → 즉시 수락/거절
  DECR flash:stock
  결과 ≥ 0  → 성공 토큰 발급 (DB 접근 없음)
  결과 < 0  → "매진" 즉시 반환

[2단계] 메시지 큐 → DB 순차 기록
  성공 토큰 → Kafka 적재 → Consumer가 순서대로 DB UPDATE
```

`DECR`이 락 없이도 안전한 이유는 Redis가 **싱글 스레드 이벤트 루프**로 명령어를 처리하기 때문이다. 10,000명이 동시에 `DECR`을 보내도 Redis 내부에서는 물리적으로 1개씩 원자적으로 처리된다.

```
DB에서 재고 차감:
  1. SELECT stock   ← 읽기
  2. stock - 1      ← 수정 (애플리케이션)
  3. UPDATE stock   ← 쓰기
  → 3단계 사이에 다른 스레드 개입 가능 → 락 필요

Redis DECR:
  읽기 + 감소 + 쓰기 → 단일 원자 명령어
  → 개입 불가 → 락 불필요
```

### 규모별 전략 선택

| 규모 | 전략 | 특징 |
|------|------|------|
| 수백 TPS | 분산 락 | 즉시 응답, 강한 일관성 |
| 수천~수만 TPS | Redis 카운터 + 메시지 큐 | 최종 일관성, 인프라 복잡도 증가 |

메시지 큐 방식의 트레이드오프:

| | 분산 락 | 메시지 큐 |
|--|--------|---------|
| 응답 방식 | 즉시 성공/실패 | "접수됐습니다" → 나중에 결과 확인 |
| 사용자 경험 | 실시간 | 폴링 or WebSocket 필요 |
| 인프라 | Redis만 | Kafka/RabbitMQ 추가 |
| 일관성 | 강한 일관성 | 최종 일관성 |

---

## 6. 결론

**어느 락이 더 좋다는 절대 기준은 없다.** 동시성 수준과 비즈니스 요구사항에 따라 달라진다.

```
재고 차감 (STOCK_OUT)
  단일 서버              → 비관적 락
  MSA / 다중 서버        → 분산 락

재고 입고 (STOCK_IN)
  동시성 낮음            → 낙관적 락
  동시성 높음            → 비관적 락 or 분산 락 고려

선착순 이벤트
  수백 TPS              → 분산 락
  수만 TPS 이상         → Redis 원자 카운터 + 메시지 큐
```

어느 락이 절대적으로 우월하지 않다. 처리해야 할 TPS, 서버 구성(단일/MSA), 실패 허용 여부에 따라 적합한 전략이 달라진다.
