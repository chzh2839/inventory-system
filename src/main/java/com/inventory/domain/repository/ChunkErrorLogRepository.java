package com.inventory.domain.repository;

import com.inventory.domain.entity.ChunkErrorLog;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface ChunkErrorLogRepository extends JpaRepository<ChunkErrorLog, Long> {
    List<ChunkErrorLog> findByJobExecutionIdOrderByCreatedAtAsc(Long jobExecutionId);
    List<ChunkErrorLog> findByResolvedFalseOrderByCreatedAtDesc();
    long countByJobExecutionIdAndHandling(Long jobExecutionId, ChunkErrorLog.ErrorHandling handling);
}
