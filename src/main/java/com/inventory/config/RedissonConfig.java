package com.inventory.config;

import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.redisson.config.Config;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

/**
 * Redisson 분산 락 클라이언트 설정
 *
 * [Redisson vs Lettuce 선택 이유]
 * ┌─────────────────┬────────────────────────────┬────────────────────────────┐
 * │ 항목             │ Lettuce (SETNX)            │ Redisson (RLock)           │
 * ├─────────────────┼────────────────────────────┼────────────────────────────┤
 * │ 락 대기 방식     │ 스핀 루프 (CPU 낭비)         │ Pub/Sub 기반 (이벤트 대기)  │
 * │ 락 만료 갱신     │ 직접 구현 필요              │ WatchDog 자동 갱신          │
 * │ 공정성 (fairness)│ 미지원                     │ RFairLock 지원              │
 * │ 재진입 (reentrant)│ 미지원                   │ 지원 (같은 스레드 재획득)    │
 * │ 구현 난이도      │ 복잡 (직접 TTL 관리)        │ 라이브러리 추상화            │
 * └─────────────────┴────────────────────────────┴────────────────────────────┘
 *
 * → 실무에서는 Redisson 사용이 압도적으로 많음 (안전성, 편의성)
 */
@Configuration
@Profile("!dev")
public class RedissonConfig {

    @Value("${spring.data.redis.host}")
    private String redisHost;

    @Value("${spring.data.redis.port}")
    private int redisPort;

    @Bean(destroyMethod = "shutdown")
    public RedissonClient redissonClient() {
        Config config = new Config();
        config.useSingleServer()
                .setAddress("redis://" + redisHost + ":" + redisPort)
                .setConnectionMinimumIdleSize(2)
                .setConnectionPoolSize(10)
                .setConnectTimeout(3000)
                .setTimeout(3000)
                .setRetryAttempts(3)
                .setRetryInterval(500);
        return Redisson.create(config);
    }
}
