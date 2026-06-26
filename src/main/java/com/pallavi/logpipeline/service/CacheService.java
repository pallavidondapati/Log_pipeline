package com.pallavi.logpipeline.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pallavi.logpipeline.model.ProcessingResult;
import com.pallavi.logpipeline.repository.ProcessingResultRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.Optional;

/**
 * Redis-first cache with automatic SQLite fallback.
 *
 * Design decision: We accept eventual consistency between Redis and SQLite
 * in exchange for fault tolerance — if Redis goes down, the API keeps serving
 * results from SQLite with no manual intervention needed.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class CacheService {

    private static final String CACHE_PREFIX = "result:";
    private static final Duration TTL = Duration.ofMinutes(30);

    private final StringRedisTemplate redisTemplate;
    private final ProcessingResultRepository resultRepository;
    private final ObjectMapper objectMapper;

    public Optional<ProcessingResult> get(String batchId) {
        String key = CACHE_PREFIX + batchId;

        // 1. Try Redis first
        try {
            String cached = redisTemplate.opsForValue().get(key);
            if (cached != null) {
                log.debug("Cache HIT (Redis) for batchId={}", batchId);
                return Optional.of(objectMapper.readValue(cached, ProcessingResult.class));
            }
        } catch (RedisConnectionFailureException e) {
            log.warn("Redis unavailable, falling back to SQLite for batchId={}", batchId);
        } catch (Exception e) {
            log.error("Redis read error for batchId={}: {}", batchId, e.getMessage());
        }

        // 2. SQLite fallback
        log.debug("Cache MISS — reading from SQLite for batchId={}", batchId);
        return resultRepository.findById(batchId);
    }

    public void put(ProcessingResult result) {
        String key = CACHE_PREFIX + result.getBatchId();

        // Always persist to SQLite (source of truth)
        resultRepository.save(result);

        // Best-effort write to Redis
        try {
            String json = objectMapper.writeValueAsString(result);
            redisTemplate.opsForValue().set(key, json, TTL);
            log.debug("Cached result in Redis, batchId={}", result.getBatchId());
        } catch (RedisConnectionFailureException e) {
            log.warn("Redis unavailable — result persisted to SQLite only, batchId={}", result.getBatchId());
        } catch (Exception e) {
            log.error("Redis write error, batchId={}: {}", result.getBatchId(), e.getMessage());
        }
    }

    public void evict(String batchId) {
        try {
            redisTemplate.delete(CACHE_PREFIX + batchId);
        } catch (Exception e) {
            log.warn("Redis eviction failed for batchId={}", batchId);
        }
    }
}
