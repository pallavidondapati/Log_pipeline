package com.pallavi.logpipeline.model;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

@Entity
@Table(name = "log_entries")
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class LogEntry {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private String id;

    @Column(nullable = false)
    private String level;           // INFO, WARN, ERROR, DEBUG

    @Column(nullable = false, length = 2000)
    private String message;

    @Column(nullable = false)
    private String source;          // service/host name

    @Column(nullable = false)
    private Instant timestamp;

    @Column
    private String errorCode;       // null for non-ERROR logs

    @Column
    private long processingTimeMs;  // set after processing
}
