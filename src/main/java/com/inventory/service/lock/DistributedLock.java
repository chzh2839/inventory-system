package com.inventory.service.lock;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import java.util.concurrent.TimeUnit;

/**
 * 분산 락 AOP 어노테이션
 *
 * 사용 예시:
 *   @DistributedLock(key = "#productId", prefix = "flash-sale")
 *   public void processFlashSale(Long productId, int qty) { ... }
 *
 * 생성되는 Redis 키: inventory:lock:flash-sale:42  (productId=42 일 때)
 * SpEL(Spring Expression Language)로 동적 키 생성 지원.
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface DistributedLock {

    /** Redis 락 키 (SpEL 표현식 지원: "#productId", "#request.productId") */
    String key();

    /** 키 앞에 붙는 도메인 구분자 (기본값: "stock") */
    String prefix() default "stock";

    /** 락 획득 최대 대기 시간 (기본값: 3초) */
    long waitTime() default 3000L;

    /** 락 최대 점유 시간 -1이면 WatchDog 자동 갱신 활성화 (기본값: 10초) */
    long leaseTime() default 10000L;

    TimeUnit timeUnit() default TimeUnit.MILLISECONDS;
}
