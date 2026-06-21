package com.inventory.domain.repository;

import com.inventory.domain.entity.BatchJobStatus;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;

public interface BatchJobStatusRepository extends JpaRepository<BatchJobStatus, Long> {
    Optional<BatchJobStatus> findBySpringBatchJobExecutionId(Long executionId);
    List<BatchJobStatus> findByStatusOrderByCreatedAtDesc(BatchJobStatus.JobRunStatus status);
    List<BatchJobStatus> findTop20ByJobNameOrderByCreatedAtDesc(String jobName);
}
