#!/usr/bin/env python3
"""
generate_and_test.py
---
Generates sample NDJSON log data and runs a simple load test against the pipeline.
Run BEFORE JMeter to verify the API is working, or use standalone to get quick numbers.

Usage:
  python generate_and_test.py --url http://localhost:8080 --requests 500 --concurrency 50
"""

import argparse
import json
import random
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

import urllib.request
import urllib.error

LEVELS   = ["INFO", "INFO", "INFO", "WARN", "ERROR"]   # ~20% errors, ~20% warns
SOURCES  = ["auth-service", "payment-svc", "api-gateway", "user-service", "inventory-svc"]
ERRORS   = ["E500", "E503", "E404", "DB_TIMEOUT", "AUTH_FAIL"]
MESSAGES = {
    "INFO":  ["Request processed successfully", "User login successful", "Cache hit", "Health check OK"],
    "WARN":  ["Slow DB query detected", "Cache miss rate high", "Retry attempt 2/3", "Memory usage at 80%"],
    "ERROR": ["Database connection timeout", "Payment gateway unreachable", "Auth token expired", "NullPointerException"],
}


def generate_log():
    level = random.choice(LEVELS)
    return {
        "level": level,
        "message": random.choice(MESSAGES[level]),
        "source": random.choice(SOURCES),
        "timestamp": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "errorCode": random.choice(ERRORS) if level == "ERROR" else None,
    }


def send_batch(url: str, batch_size: int = 50):
    logs = [json.dumps(generate_log()) for _ in range(batch_size)]
    payload = json.dumps({"logs": logs}).encode("utf-8")

    req = urllib.request.Request(
        f"{url}/api/logs/ingest",
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )

    start = time.time()
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            latency_ms = (time.time() - start) * 1000
            result = json.loads(resp.read())
            return {"success": True, "latency_ms": latency_ms, "totalLogs": result.get("totalLogs", 0)}
    except urllib.error.URLError as e:
        latency_ms = (time.time() - start) * 1000
        return {"success": False, "latency_ms": latency_ms, "error": str(e)}


def run_load_test(url: str, num_requests: int, concurrency: int, batch_size: int):
    print(f"\n{'='*60}")
    print(f"  Distributed Log Pipeline — Load Test")
    print(f"  URL:         {url}")
    print(f"  Requests:    {num_requests}")
    print(f"  Concurrency: {concurrency}")
    print(f"  Batch size:  {batch_size} logs/request")
    print(f"  Total logs:  {num_requests * batch_size:,}")
    print(f"{'='*60}\n")

    latencies = []
    errors = 0
    start_total = time.time()

    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        futures = [pool.submit(send_batch, url, batch_size) for _ in range(num_requests)]
        for i, future in enumerate(as_completed(futures), 1):
            result = future.result()
            if result["success"]:
                latencies.append(result["latency_ms"])
            else:
                errors += 1
            if i % 50 == 0:
                print(f"  Progress: {i}/{num_requests} requests completed...")

    total_time = time.time() - start_total
    latencies.sort()

    print(f"\n{'='*60}")
    print(f"  RESULTS")
    print(f"{'='*60}")
    print(f"  Total time:     {total_time:.2f}s")
    print(f"  Successful:     {len(latencies)}/{num_requests}")
    print(f"  Errors:         {errors}")
    print(f"  Throughput:     {len(latencies)/total_time:.1f} req/s")
    print(f"  Logs/sec:       {len(latencies)*batch_size/total_time:.0f}")
    if latencies:
        p50  = latencies[int(len(latencies)*0.50)]
        p95  = latencies[int(len(latencies)*0.95)]
        p99  = latencies[int(len(latencies)*0.99)]
        print(f"  Latency p50:    {p50:.1f}ms")
        print(f"  Latency p95:    {p95:.1f}ms   ← put this in your resume")
        print(f"  Latency p99:    {p99:.1f}ms")
        print(f"  Latency max:    {max(latencies):.1f}ms")
    print(f"{'='*60}\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://localhost:8080")
    parser.add_argument("--requests", type=int, default=500)
    parser.add_argument("--concurrency", type=int, default=50)
    parser.add_argument("--batch-size", type=int, default=50)
    args = parser.parse_args()

    run_load_test(args.url, args.requests, args.concurrency, args.batch_size)
