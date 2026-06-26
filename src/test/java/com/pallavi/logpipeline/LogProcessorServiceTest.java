package com.pallavi.logpipeline;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pallavi.logpipeline.model.ProcessingResult;
import com.pallavi.logpipeline.repository.LogRepository;
import com.pallavi.logpipeline.service.CacheService;
import com.pallavi.logpipeline.service.LogProcessorService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.List;
import java.util.concurrent.Executors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class LogProcessorServiceTest {

    private LogProcessorService processorService;

    @Mock
    private LogRepository logRepository;

    @Mock
    private CacheService cacheService;

    @BeforeEach
    void setUp() {
        processorService = new LogProcessorService(
                logRepository,
                cacheService,
                new ObjectMapper(),
                Executors.newFixedThreadPool(4)
        );
        when(logRepository.saveAll(any())).thenReturn(List.of());
    }

    @Test
    void processBatch_countsLevelssCorrectly() {
        List<String> logs = List.of(
                "{\"level\":\"ERROR\",\"message\":\"Something broke\",\"source\":\"svc-a\",\"timestamp\":\"2025-01-01T00:00:00Z\",\"errorCode\":\"E500\"}",
                "{\"level\":\"WARN\",\"message\":\"Slow response\",\"source\":\"svc-b\",\"timestamp\":\"2025-01-01T00:00:01Z\"}",
                "{\"level\":\"INFO\",\"message\":\"Request ok\",\"source\":\"svc-c\",\"timestamp\":\"2025-01-01T00:00:02Z\"}",
                "{\"level\":\"INFO\",\"message\":\"Request ok\",\"source\":\"svc-c\",\"timestamp\":\"2025-01-01T00:00:03Z\"}"
        );

        ProcessingResult result = processorService.processBatch(logs, "test-batch-001");

        assertThat(result.getTotalLogs()).isEqualTo(4);
        assertThat(result.getErrorCount()).isEqualTo(1);
        assertThat(result.getWarnCount()).isEqualTo(1);
        assertThat(result.getInfoCount()).isEqualTo(2);
        assertThat(result.getTopErrorCode()).isEqualTo("E500");
    }

    @Test
    void processBatch_handlesLargeBatchConcurrently() {
        // 1000 logs — verifies the thread pool handles load without dropping entries
        List<String> logs = IntStream.range(0, 1000)
                .mapToObj(i -> String.format(
                        "{\"level\":\"INFO\",\"message\":\"msg %d\",\"source\":\"svc\",\"timestamp\":\"2025-01-01T00:00:00Z\"}", i))
                .toList();

        ProcessingResult result = processorService.processBatch(logs, "large-batch");

        assertThat(result.getTotalLogs()).isEqualTo(1000);
        assertThat(result.getProcessingTimeMs()).isGreaterThan(0);
    }

    @Test
    void processBatch_gracefullyHandlesMalformedLogs() {
        List<String> logs = List.of(
                "this is not json",
                "{\"level\":\"INFO\",\"message\":\"valid\",\"source\":\"svc\",\"timestamp\":\"2025-01-01T00:00:00Z\"}"
        );

        // Should not throw — malformed logs become ERROR entries internally
        ProcessingResult result = processorService.processBatch(logs, "malformed-batch");

        assertThat(result.getTotalLogs()).isEqualTo(2);
    }
}
