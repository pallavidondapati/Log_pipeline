package com.pallavi.logpipeline;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableAsync;

@SpringBootApplication
@EnableAsync
public class LogPipelineApplication {
    public static void main(String[] args) {
        SpringApplication.run(LogPipelineApplication.class, args);
    }
}
