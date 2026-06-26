package com.pallavi.logpipeline.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.concurrent.Executor;
import java.util.concurrent.ThreadPoolExecutor;

@Configuration
public class PipelineConfig {

    @Value("${pipeline.thread-pool-size:8}")
    private int threadPoolSize;

    @Value("${kafka.topic.logs:raw-logs}")
    private String logTopic;

    /**
     * Fixed thread pool for parallel log processing.
     * Uses CallerRunsPolicy so the Kafka consumer thread slows down
     * instead of dropping messages when the queue is full — 
     * a deliberate backpressure decision to avoid data loss.
     */
    @Bean(name = "logProcessorExecutor")
    public Executor logProcessorExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(threadPoolSize);
        executor.setMaxPoolSize(threadPoolSize * 2);
        executor.setQueueCapacity(500);
        executor.setThreadNamePrefix("log-processor-");
        executor.setRejectedExecutionHandler(new ThreadPoolExecutor.CallerRunsPolicy());
        executor.initialize();
        return executor;
    }

    /**
     * Kafka topic — 3 partitions so multiple consumer instances
     * can process in parallel when scaled horizontally.
     */
    @Bean
    public NewTopic logsTopic() {
        return TopicBuilder.name(logTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }
}
