package com.pallavi.logpipeline.model;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

@Entity
@Table(name = "processing_results")
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ProcessingResult {

    @Id
    private String batchId;

    @Column(nullable = false)
    private int totalLogs;

    @Column(nullable = false)
    private int errorCount;

    @Column(nullable = false)
    private int warnCount;

    @Column(nullable = false)
    private int infoCount;

    @Column(nullable = false)
    private long processingTimeMs;

    @Column(nullable = false)
    private Instant processedAt;

    @Column
    private String topErrorCode;    // most frequent error code in batch
}
