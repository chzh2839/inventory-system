package com.inventory.service.lock;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Redis 분산 락 서비스 (Redisson 기반)
 *
 * ┌──────────────────────────────────────────────────────────────────────────┐
 * │  분산 락이 필요한 시나리오                                                  │
 * │                                                                          │
 * │  단일 서버: 비관적 락(DB 락)으로 충분                                       │
 * │  MSA / 다중 서버 환경:                                                     │
 * │    → 서버 A의 JVM 락 / DB 비관적 락은 서버 B에 영향 없음                    │
 * │    → Redis 분산 락만이 전체 서버 인스턴스에 걸쳐 동시성 보장                 │
 * │                                                                          │
 * │  [이 프로젝트에서의 적용 위치]                                              │
 * │  플래시 세일 / 이벤트 재고 차감                                             │
 * │    → 극단적인 트래픽 집중 구간 (수백 TPS 동시 요청)                         │
 * │    → 다중 WAS 인스턴스 배포 환경                                            │
 * │    → DB 비관적 락 대기로 인한 커넥션 풀 고갈 방지                           │
 * └──────────────────────────────────────────────────────────────────────────┘
 *
 * [Redisson RLock 동작 원리]
 *
 *  1. tryLock(waitTime, leaseTime)
 *     - Redis에 SETNX + TTL 명령으로 락 획득 시도
 *     - 이미 잠긴 경우 Pub/Sub 채널 구독 대기 (스핀 X)
 *     - waitTime 초과 시 false 반환 → 락 획득 실패 예외
 *
 *  2. WatchDog (leaseTime = -1 일 때 활성화)
 *     - 기본 lockWatchdogTimeout(30초)마다 TTL 자동 갱신
 *     - 서버 장애로 unlock 못 해도 TTL로 자동 해제 → 데드락 방지
 *     - leaseTime 명시 시 WatchDog 비활성화 (TTL 고정)
 *
 *  3. unlock()
 *     - Lua 스크립트로 원자적 해제 + Pub/Sub 알림
 *     - 다른 대기 스레드가 즉시 락 획득 가능
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class DistributedLockService {

    private final RedissonClient redissonClient;

    @Value("${inventory.lock.distributed.key-prefix:inventory:lock:}")
    private String keyPrefix;

    @Value("${inventory.lock.distributed.wait-time:3000}")
    private long defaultWaitTime;

    @Value("${inventory.lock.distributed.lease-time:10000}")
    private long defaultLeaseTime;

    /**
     * 분산 락 획득 후 작업 실행 (반환값 있음)
     *
     * @param lockKey   락 키 (네임스페이스 제외)
     * @param waitTime  락 획득 최대 대기 시간 (ms)
     * @param leaseTime 락 최대 점유 시간 (ms), -1이면 WatchDog 활성화
     * @param supplier  락 보호 구간에서 실행할 로직
     */
    public <T> T executeWithLock(String lockKey, long waitTime, long leaseTime, Supplier<T> supplier) {
        String fullKey = keyPrefix + lockKey;
        RLock lock = redissonClient.getLock(fullKey);

        boolean acquired = false;
        try {
            // tryLock: waitTime 동안 락 획득 시도
            // leaseTime: -1이면 WatchDog 자동 갱신, 양수면 TTL 고정
            acquired = lock.tryLock(waitTime, leaseTime, TimeUnit.MILLISECONDS);

            if (!acquired) {
                log.warn("[분산 락] 락 획득 실패 (타임아웃): key={}, waitTime={}ms", fullKey, waitTime);
                throw new DistributedLockException(
                        String.format("분산 락 획득 실패: 다른 요청이 처리 중입니다. (key=%s)", fullKey));
            }

            log.debug("[분산 락] 락 획득 성공: key={}", fullKey);
            return supplier.get();

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new DistributedLockException("분산 락 대기 중 인터럽트 발생: " + fullKey, e);
        } finally {
            // 반드시 현재 스레드가 획득한 락만 해제 (isHeldByCurrentThread 체크)
            if (acquired && lock.isHeldByCurrentThread()) {
                lock.unlock();
                log.debug("[분산 락] 락 해제: key={}", fullKey);
            }
        }
    }

    /**
     * 기본 설정값으로 실행 (application.yml 값 사용)
     */
    public <T> T executeWithLock(String lockKey, Supplier<T> supplier) {
        return executeWithLock(lockKey, defaultWaitTime, defaultLeaseTime, supplier);
    }

    /**
     * 반환값 없는 버전 (void 작업)
     */
    public void executeWithLock(String lockKey, Runnable runnable) {
        executeWithLock(lockKey, () -> {
            runnable.run();
            return null;
        });
    }

    /**
     * 상품 ID 기반 락 키 생성 헬퍼
     * 같은 상품에 대한 요청만 직렬화 → 다른 상품은 병렬 처리 가능
     */
    public String productLockKey(String prefix, Long productId) {
        return prefix + ":" + productId;
    }
}
