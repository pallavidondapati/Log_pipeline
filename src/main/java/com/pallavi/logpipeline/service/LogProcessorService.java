package com.pallavi.logpipeline.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pallavi.logpipeline.model.LogEntry;
import com.pallavi.logpipeline.model.ProcessingResult;
import com.pallavi.logpipeline.repository.LogRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Parallel log processing using ExecutorService + ReentrantLock.
 *
 * Why ReentrantLock over synchronized:
 * - tryLock() lets us bail out instead of blocking forever under high contention
 * - Explicit lock/unlock makes the critical section obvious to code reviewers
 * - Allows future upgrade to ReadWriteLock if reads dominate writes
 */
@Service
@Slf4j
@RequiredArgsConstructor
public class LogProcessorService {

    private final LogRepository logRepository;
    private final CacheService cacheService;
    private final ObjectMapper objectMapper;

    @Qualifier("logProcessorExecutor")
    private final java.util.concurrent.ExecutorService executor;

    // Shared mutable state protected by ReentrantLock
    private final Map<String, AtomicInteger> errorCodeFrequency = new ConcurrentHashMap<>();
    private final ReentrantLock resultsLock = new ReentrantLock();

    /**
     * Processes a batch of raw log JSON strings in parallel.
     * Each log is parsed and analyzed on a worker thread from the pool;
     * aggregation into the result is synchronized via ReentrantLock.
     *
     * @param rawLogs  list of JSON strings (from Kafka or REST)
     * @param batchId  unique ID for this batch
     * @return ProcessingResult with aggregated stats
     */
    public ProcessingResult processBatch(List<String> rawLogs, String batchId) {
        long start = System.currentTimeMillis();

        // Atomic counters — safe for concurrent increment without locking
        AtomicInteger errorCount = new AtomicInteger(0);
        AtomicInteger warnCount  = new AtomicInteger(0);
        AtomicInteger infoCount  = new AtomicInteger(0);

        // Submit one task per log entry to the thread pool
        List<Future<LogEntry>> futures = rawLogs.stream()
                .map(raw -> executor.submit(() -> parseAndAnalyze(raw)))
                .toList();

        // Collect results — Future.get() blocks until each worker finishes
        List<LogEntry> processed = new ArrayList<>();
        for (Future<LogEntry> future : futures) {
            try {
                LogEntry entry = future.get(5, TimeUnit.SECONDS);
                processed.add(entry);
                switch (entry.getLevel()) {
                    case "ERROR" -> {
                        errorCount.incrementAndGet();
                        // Track error code frequency (thread-safe via ConcurrentHashMap)
                        if (entry.getErrorCode() != null) {
                            errorCodeFrequency
                                .computeIfAbsent(entry.getErrorCode(), k -> new AtomicInteger(0))
                                .incrementAndGet();
                        }
                    }
                    case "WARN"  -> warnCount.incrementAndGet();
                    case "INFO"  -> infoCount.incrementAndGet();
                }
            } catch (TimeoutException e) {
                log.warn("Log processing timed out for one entry in batchId={}", batchId);
            } catch (Exception e) {
                log.error("Failed to process log entry in batchId={}: {}", batchId, e.getMessage());
            }
        }

        // Bulk-save to SQLite (JPA batch insert)
        logRepository.saveAll(processed);

        // ReentrantLock guards the aggregation write to shared state
        ProcessingResult result;
        resultsLock.lock();
        try {
            String topError = errorCodeFrequency.entrySet().stream()
                    .max(Map.Entry.comparingByValue(Comparator.comparingInt(AtomicInteger::get)))
                    .map(Map.Entry::getKey)
                    .orElse(null);

            long elapsed = System.currentTimeMillis() - start;

            result = ProcessingResult.builder()
                    .batchId(batchId)
                    .totalLogs(processed.size())
                    .errorCount(errorCount.get())
                    .warnCount(warnCount.get())
                    .infoCount(infoCount.get())
                    .processingTimeMs(elapsed)
                    .processedAt(Instant.now())
                    .topErrorCode(topError)
                    .build();

        } finally {
            resultsLock.unlock(); // always release, even on exception
        }

        // Cache the result (Redis-first, SQLite fallback)
        cacheService.put(result);

        log.info("Batch {} processed: {} logs in {}ms (errors={}, warns={}, infos={})",
                batchId, processed.size(), result.getProcessingTimeMs(),
                errorCount.get(), warnCount.get(), infoCount.get());

        return result;
    }

    /**
     * Parses a raw JSON log string into a LogEntry and simulates analysis.
     * Runs on a worker thread from the ExecutorService pool.
     */
    private LogEntry parseAndAnalyze(String raw) {
        long start = System.currentTimeMillis();
        try {
            Map<String, Object> map = objectMapper.readValue(raw, Map.class);

            LogEntry entry = LogEntry.builder()
                    .level(String.valueOf(map.getOrDefault("level", "INFO")).toUpperCase())
                    .message(String.valueOf(map.getOrDefault("message", "")))
                    .source(String.valueOf(map.getOrDefault("source", "unknown")))
                    .timestamp(Instant.parse(String.valueOf(
                            map.getOrDefault("timestamp", Instant.now().toString()))))
                    .errorCode(map.containsKey("errorCode")
                            ? String.valueOf(map.get("errorCode")) : null)
                    .processingTimeMs(System.currentTimeMillis() - start)
                    .build();

            return entry;

        } catch (Exception e) {
            log.error("Failed to parse log entry: {}", e.getMessage());
            // Return a placeholder rather than failing the whole batch
            return LogEntry.builder()
                    .level("ERROR")
                    .message("PARSE_FAILURE: " + raw)
                    .source("pipeline-internal")
                    .timestamp(Instant.now())
                    .errorCode("PARSE_ERR")
                    .processingTimeMs(System.currentTimeMillis() - start)
                    .build();
        }
    }
}

