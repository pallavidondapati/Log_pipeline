package com.pallavi.logpipeline.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.*;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Reads log files from S3 and returns raw lines for processing.
 *
 * In production, this is triggered by an AWS Lambda function on
 * s3:ObjectCreated events — Lambda calls POST /api/s3/ingest?key=<object-key>
 * which triggers fetchAndProcess() here.
 */
@Service
@Slf4j
public class S3Service {

    private final S3Client s3Client;

    @Value("${aws.s3.bucket-name}")
    private String bucketName;

    public S3Service(@Value("${aws.region:ap-south-1}") String region) {
        this.s3Client = S3Client.builder()
                .region(Region.of(region))
                .credentialsProvider(DefaultCredentialsProvider.create())
                .build();
    }

    /**
     * Downloads a log file from S3 and returns its lines as a list.
     * Expects one JSON log object per line (NDJSON format).
     */
    public List<String> fetchLogFile(String s3Key) {
        log.info("Fetching log file from S3: bucket={}, key={}", bucketName, s3Key);

        GetObjectRequest request = GetObjectRequest.builder()
                .bucket(bucketName)
                .key(s3Key)
                .build();

        try (var s3Object = s3Client.getObject(request);
             var reader = new BufferedReader(new InputStreamReader(s3Object))) {

            List<String> lines = reader.lines()
                    .filter(line -> !line.isBlank())
                    .collect(Collectors.toList());

            log.info("Fetched {} log lines from s3://{}/{}", lines.size(), bucketName, s3Key);
            return lines;

        } catch (S3Exception e) {
            log.error("S3 fetch failed for key={}: {}", s3Key, e.getMessage());
            throw new RuntimeException("S3 fetch failed: " + e.getMessage(), e);
        } catch (Exception e) {
            log.error("Unexpected error reading S3 object key={}: {}", s3Key, e.getMessage());
            throw new RuntimeException("S3 read error", e);
        }
    }

    /**
     * Uploads a log file to S3 (useful for testing — generate sample logs and upload).
     */
    public String uploadLogFile(String key, byte[] content) {
        PutObjectRequest request = PutObjectRequest.builder()
                .bucket(bucketName)
                .key(key)
                .contentType("application/x-ndjson")
                .build();

        s3Client.putObject(request, RequestBody.fromBytes(content));
        log.info("Uploaded log file to s3://{}/{}", bucketName, key);
        return "s3://" + bucketName + "/" + key;
    }
}
