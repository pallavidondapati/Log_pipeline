package com.pallavi.logpipeline.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

@Configuration
public class PipelineConfig {

    @Value("${pipeline.thread-pool-size:8}")
    private int threadPoolSize;

    @Value("${kafka.topic.logs:raw-logs}")
    private String logTopic;

    @Bean(name = "logProcessorExecutor")
    public ExecutorService logProcessorExecutor() {
        return new ThreadPoolExecutor(
            threadPoolSize,
            threadPoolSize * 2,
            60L, TimeUnit.SECONDS,
            new LinkedBlockingQueue<>(500),
            r -> new Thread(r, "log-processor-" + r.hashCode()),
            new ThreadPoolExecutor.CallerRunsPolicy()
        );
    }

    @Bean
    public NewTopic logsTopic() {
        return TopicBuilder.name(logTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }
}
