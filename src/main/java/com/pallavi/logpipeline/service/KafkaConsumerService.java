package com.pallavi.logpipeline.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Kafka consumer that accumulates messages into micro-batches per partition,
 * then triggers batch processing once a threshold is reached.
 *
 * Batching decision: Kafka delivers messages one-at-a-time in this listener,
 * but we buffer them to avoid the overhead of calling processBatch() for 
 * every single log — especially important under high throughput.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class KafkaConsumerService {

    private static final int BATCH_THRESHOLD = 100;

    private final LogProcessorService logProcessorService;

    // Per-partition buffer — ConcurrentHashMap ensures thread-safe partition isolation
    private final Map<Integer, List<String>> partitionBuffers = new ConcurrentHashMap<>();

    @KafkaListener(topics = "${kafka.topic.logs:raw-logs}", groupId = "${spring.kafka.consumer.group-id}")
    public void consume(
            @Payload String message,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition) {

        partitionBuffers.computeIfAbsent(partition, k -> new ArrayList<>()).add(message);

        List<String> buffer = partitionBuffers.get(partition);
        if (buffer.size() >= BATCH_THRESHOLD) {
            flushBuffer(partition, buffer);
        }
    }

    private void flushBuffer(int partition, List<String> buffer) {
        List<String> batch = new ArrayList<>(buffer);
        buffer.clear();
        String batchId = "kafka-p" + partition + "-" + UUID.randomUUID().toString().substring(0, 8);
        log.info("Flushing Kafka buffer: partition={}, batchSize={}, batchId={}", partition, batch.size(), batchId);
        logProcessorService.processBatch(batch, batchId);
    }
}
