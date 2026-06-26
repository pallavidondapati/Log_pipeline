package com.pallavi.logpipeline.controller;

import com.pallavi.logpipeline.model.ProcessingResult;
import com.pallavi.logpipeline.repository.ProcessingResultRepository;
import com.pallavi.logpipeline.service.CacheService;
import com.pallavi.logpipeline.service.KafkaProducerService;
import com.pallavi.logpipeline.service.LogProcessorService;
import com.pallavi.logpipeline.service.S3Service;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api")
@RequiredArgsConstructor
@Slf4j
public class LogController {

    private final LogProcessorService processorService;
    private final KafkaProducerService kafkaProducer;
    private final CacheService cacheService;
    private final S3Service s3Service;
    private final ProcessingResultRepository resultRepository;

    /**
     * Direct batch ingest — bypasses Kafka, processes immediately.
     * Used by JMeter for load testing.
     * POST /api/logs/ingest
     * Body: { "logs": ["{ \"level\": \"ERROR\", ... }", ...] }
     */
    @PostMapping("/logs/ingest")
    public ResponseEntity<ProcessingResult> ingestDirect(@RequestBody Map<String, List<String>> body) {
        List<String> logs = body.get("logs");
        if (logs == null || logs.isEmpty()) {
            return ResponseEntity.badRequest().build();
        }
        String batchId = UUID.randomUUID().toString();
        ProcessingResult result = processorService.processBatch(logs, batchId);
        return ResponseEntity.ok(result);
    }

    /**
     * Kafka-backed ingest — publishes to Kafka topic, returns batchId immediately.
     * Consumer picks up and processes asynchronously.
     * POST /api/logs/publish
     */
    @PostMapping("/logs/publish")
    public ResponseEntity<Map<String, String>> publishToKafka(@RequestBody Map<String, List<String>> body) {
        List<String> logs = body.get("logs");
        if (logs == null || logs.isEmpty()) {
            return ResponseEntity.badRequest().build();
        }
        String batchId = UUID.randomUUID().toString();
        kafkaProducer.publishBatch(batchId, logs);
        return ResponseEntity.accepted().body(Map.of(
                "batchId", batchId,
                "status", "queued",
                "logsPublished", String.valueOf(logs.size())
        ));
    }

    /**
     * Triggered by AWS Lambda on s3:ObjectCreated event.
     * POST /api/s3/ingest?key=logs/2025-01-01.ndjson
     */
    @PostMapping("/s3/ingest")
    public ResponseEntity<ProcessingResult> ingestFromS3(@RequestParam String key) {
        List<String> lines = s3Service.fetchLogFile(key);
        String batchId = "s3-" + UUID.randomUUID().toString().substring(0, 8);
        ProcessingResult result = processorService.processBatch(lines, batchId);
        return ResponseEntity.ok(result);
    }

    /**
     * Get result by batchId — Redis-first, SQLite fallback.
     * GET /api/results/{batchId}
     */
    @GetMapping("/results/{batchId}")
    public ResponseEntity<ProcessingResult> getResult(@PathVariable String batchId) {
        return cacheService.get(batchId)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }

    /**
     * Get 10 most recent batch results.
     * GET /api/results
     */
    @GetMapping("/results")
    public ResponseEntity<List<ProcessingResult>> getRecentResults() {
        return ResponseEntity.ok(resultRepository.findTop10ByOrderByProcessedAtDesc());
    }

    /**
     * Health check beyond /actuator/health — shows pipeline-specific state.
     * GET /api/health
     */
    @GetMapping("/health")
    public ResponseEntity<Map<String, String>> health() {
        return ResponseEntity.ok(Map.of(
                "status", "UP",
                "pipeline", "Distributed Log Processing Pipeline",
                "version", "1.0.0"
        ));
    }
}
