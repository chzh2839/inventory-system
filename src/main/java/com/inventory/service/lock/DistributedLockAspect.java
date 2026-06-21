package com.inventory.service.lock;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.reflect.MethodSignature;
import org.springframework.context.expression.MethodBasedEvaluationContext;
import org.springframework.core.DefaultParameterNameDiscoverer;
import org.springframework.expression.EvaluationContext;
import org.springframework.expression.ExpressionParser;
import org.springframework.expression.spel.standard.SpelExpressionParser;
import org.springframework.stereotype.Component;

import java.lang.reflect.Method;

/**
 * @DistributedLock AOP Aspect
 *
 * 어노테이션 하나로 분산 락 적용:
 *   @DistributedLock(key = "#productId", prefix = "flash-sale")
 *   public void processFlashSale(Long productId, ...) { ... }
 *
 * [AOP 트랜잭션 순서 주의]
 * 분산 락(@DistributedLock) > 트랜잭션(@Transactional) 순서로 적용되어야 함.
 * 락 해제 후 트랜잭션이 커밋되면 다른 서버가 커밋 전 데이터를 볼 수 있어 정합성 깨짐.
 *
 * 해결: @DistributedLock AOP는 @Order(Ordered.LOWEST_PRECEDENCE - 1) 설정으로
 *       트랜잭션 AOP(LOWEST_PRECEDENCE)보다 바깥쪽에서 감싸도록 강제.
 *       → [락 획득] → [트랜잭션 시작] → [로직] → [트랜잭션 커밋] → [락 해제]
 */
@Slf4j
@Aspect
@Component
@RequiredArgsConstructor
public class DistributedLockAspect {

    private final DistributedLockService distributedLockService;
    private final ExpressionParser spelParser = new SpelExpressionParser();
    private final DefaultParameterNameDiscoverer nameDiscoverer = new DefaultParameterNameDiscoverer();

    @Around("@annotation(distributedLock)")
    public Object around(ProceedingJoinPoint joinPoint, DistributedLock distributedLock) throws Throwable {
        String lockKey = resolveKey(joinPoint, distributedLock);
        String fullKey = distributedLock.prefix() + ":" + lockKey;

        log.debug("[분산 락 AOP] 락 획득 시도: key={}", fullKey);

        return distributedLockService.executeWithLock(
                fullKey,
                distributedLock.waitTime(),
                distributedLock.leaseTime(),
                () -> {
                    try {
                        return joinPoint.proceed();
                    } catch (Throwable t) {
                        if (t instanceof RuntimeException re) throw re;
                        throw new RuntimeException(t);
                    }
                }
        );
    }

    /**
     * SpEL로 동적 락 키 생성
     * @DistributedLock(key = "#request.productId") → 실제 productId 값으로 변환
     */
    private String resolveKey(ProceedingJoinPoint joinPoint, DistributedLock lock) {
        Method method = ((MethodSignature) joinPoint.getSignature()).getMethod();
        EvaluationContext context = new MethodBasedEvaluationContext(
                joinPoint.getTarget(),
                method,
                joinPoint.getArgs(),
                nameDiscoverer
        );

        try {
            Object value = spelParser.parseExpression(lock.key()).getValue(context);
            return value != null ? value.toString() : lock.key();
        } catch (Exception e) {
            // SpEL 파싱 실패 시 키 그대로 사용 (리터럴 키)
            log.warn("[분산 락 AOP] SpEL 파싱 실패, 리터럴 키 사용: key={}, error={}", lock.key(), e.getMessage());
            return lock.key();
        }
    }
}
