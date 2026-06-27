package com.inventory.config;

import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.redisson.config.Config;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

/**
 * 로컬 개발용 Redisson 설정 (dev 프로파일 전용)
 *
 * lazyInitialization=true: 기동 시 Redis 연결하지 않음.
 * 첫 getLock() 호출 시에 연결 시도 → Redis 없으면 그 때 예외 발생.
 * Redis 없이도 앱 기동 및 기본 재고 API 사용 가능.
 */
@Configuration
@Profile("dev")
public class DevRedissonConfig {

    @Value("${spring.data.redis.host}")
    private String redisHost;

    @Value("${spring.data.redis.port}")
    private int redisPort;

    @Bean(destroyMethod = "shutdown")
    public RedissonClient redissonClient() {
        Config config = new Config();
        config.setLazyInitialization(true);
        config.useSingleServer()
                .setAddress("redis://" + redisHost + ":" + redisPort)
                .setConnectionMinimumIdleSize(1)
                .setConnectionPoolSize(2)
                .setConnectTimeout(3000)
                .setTimeout(3000)
                .setRetryAttempts(0);
        return Redisson.create(config);
    }
}