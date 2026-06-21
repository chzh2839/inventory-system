package com.inventory.config;

import org.springframework.context.annotation.Configuration;
import org.springframework.data.jpa.repository.config.EnableJpaAuditing;
import org.springframework.retry.annotation.EnableRetry;

/**
 * JPA Auditing: @CreatedDate, @LastModifiedDate 자동 처리
 * EnableRetry: @Retryable 낙관적 락 재시도 활성화
 */
@Configuration
@EnableJpaAuditing
@EnableRetry
public class AppConfig {
}
