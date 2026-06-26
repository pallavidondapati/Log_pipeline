# Contributing

Contributions are welcome. Here's how to get started.

## Getting Started

1. Fork the repository
2. Create a feature branch: `git checkout -b feature/your-feature`
3. Run tests locally: `mvn clean test`
4. Commit with a descriptive message
5. Open a pull request against `main`

## Development Setup

```bash
# Start dependencies (Kafka + Redis)
docker-compose up zookeeper kafka redis -d

# Run the app locally
mvn spring-boot:run

# Run tests
mvn test

# Load test (requires app running)
python generate_and_test.py --url http://localhost:8080 --requests 200 --concurrency 20
```

## Areas Open for Contribution

- **Additional log parsers** — support for Apache/Nginx log formats beyond NDJSON
- **Metrics endpoint** — expose Prometheus-compatible metrics via `/actuator/prometheus`
- **Dead letter queue** — handle Kafka consumer failures with a DLQ topic
- **Grafana dashboard** — visualize error rates and throughput from stored results
- **Kubernetes manifests** — Helm chart for multi-replica EC2 or EKS deployment

## Pull Request Guidelines

- Keep PRs focused — one feature or fix per PR
- Include at least one test for new functionality
- Update this README if you add a new environment variable
- All tests must pass in CI before merge

## Code Style

- Follow standard Java naming conventions
- Use Lombok annotations to reduce boilerplate
- Add a one-line comment explaining *why* for any non-obvious decision (see `CacheService.java` for examples)

## Reporting Issues

Open a GitHub Issue with:
- What you expected to happen
- What actually happened
- Steps to reproduce
- Java version and OS
