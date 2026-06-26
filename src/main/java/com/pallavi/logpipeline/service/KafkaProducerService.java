package com.pallavi.logpipeline.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.concurrent.CompletableFuture;

@Service
@RequiredArgsConstructor
@Slf4j
public class KafkaProducerService {

    private final KafkaTemplate<String, String> kafkaTemplate;

    @Value("${kafka.topic.logs:raw-logs}")
    private String logTopic;

    /**
     * Publishes a single raw log JSON to the Kafka topic.
     * Fire-and-forget with async callback for error logging.
     */
    public void publishLog(String key, String rawLogJson) {
        CompletableFuture<SendResult<String, String>> future =
                kafkaTemplate.send(logTopic, key, rawLogJson);

        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to publish log to Kafka, key={}: {}", key, ex.getMessage());
            } else {
                log.debug("Published log to Kafka partition={}, offset={}",
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }
        });
    }

    /**
     * Publishes a batch of raw log JSONs — each on its own Kafka message.
     * Keys are derived from index so related logs land on the same partition.
     */
    public void publishBatch(String batchId, List<String> rawLogs) {
        for (int i = 0; i < rawLogs.size(); i++) {
            publishLog(batchId + "-" + i, rawLogs.get(i));
        }
        log.info("Published {} logs to Kafka topic={}, batchId={}", rawLogs.size(), logTopic, batchId);
    }
}
