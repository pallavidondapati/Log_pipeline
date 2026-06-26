package com.pallavi.logpipeline.repository;

import com.pallavi.logpipeline.model.ProcessingResult;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public interface ProcessingResultRepository extends JpaRepository<ProcessingResult, String> {
    List<ProcessingResult> findTop10ByOrderByProcessedAtDesc();
}
