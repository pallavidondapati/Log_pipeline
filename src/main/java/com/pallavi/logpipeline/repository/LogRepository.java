package com.pallavi.logpipeline.repository;

import com.pallavi.logpipeline.model.LogEntry;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.util.List;

@Repository
public interface LogRepository extends JpaRepository<LogEntry, String> {

    List<LogEntry> findByLevel(String level);

    List<LogEntry> findBySource(String source);

    List<LogEntry> findByTimestampBetween(Instant start, Instant end);

    @Query("SELECT l.errorCode, COUNT(l) FROM LogEntry l WHERE l.level = 'ERROR' " +
           "GROUP BY l.errorCode ORDER BY COUNT(l) DESC")
    List<Object[]> findTopErrorCodes();
}
