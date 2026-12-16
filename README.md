# API monitoring and latency anomaly detection

[![API monitor tests](https://github.com/charan22-eng/Api-Failure-Prediction-System/actions/workflows/api-monitor.yml/badge.svg)](https://github.com/charan22-eng/Api-Failure-Prediction-System/actions/workflows/api-monitor.yml)

This project tracks HTTP status and response time across multiple endpoints. A Spring Boot poller sends measurements through Kafka. A Python worker flags unusual latency with Isolation Forest, and a React dashboard charts the results.

**What does an alert mean?** The system flags an observation that has already occurred. Predicting an outage in advance would require a defined forecast window, labeled incidents and a separate evaluation.

## Data flow

~~~mermaid
flowchart LR
    A[(MongoDB targets)] --> B[Spring Boot poller]
    B --> C[Kafka]
    C --> D[Python consumer]
    D --> E[Isolation Forest and status rule]
    E --> F[(MongoDB logs)]
    F --> G[FastAPI]
    G --> H[React dashboard]
~~~

- The [Java poller](api-monitor/src/main/java/com/example/apimonitor/ApiPollingService.java) schedules a cycle every five seconds and visits active targets sequentially. One slow target can delay the next measurement.
- The [Python service](ml-service/main.py) begins training after 50 samples and retains up to 1,000 response times. Targets share a latency baseline, so a consistently slower endpoint can stand out even when healthy.
- A non-2xx status triggers a flag independently of the model. The poller currently records a generic 500 on exceptions, which can obscure the difference between a transport failure and an HTTP error.

## Run locally

Install Docker with Compose. From the directory containing [docker-compose.yml](docker-compose.yml), run

~~~sh
docker compose up -d --build
docker compose ps
docker compose logs -f springboot python-ml
~~~

1. Open the [dashboard](http://localhost) and inspect the initial targets. Their availability depends on third-party services.
2. Check [service health](http://localhost:8000/health) for the sample count and training status. Inspect [recent observations](http://localhost:8000/logs) alongside the chart.
3. Use an endpoint you control to compare an ordinary response, a delayed response and a failed request. A failure triggers the status rule. A slow response depends on the learned baseline.

Keep this demo on a trusted development machine. To stop it, run `docker compose stop`. Restart with `docker compose up -d`. To rebuild the dashboard after an edit, use `docker compose up -d --build react-dashboard`.

## Verify the poller

With Java 17 and Maven installed, run the same tests as [GitHub Actions](.github/workflows/api-monitor.yml).

~~~sh
mvn -f api-monitor/pom.xml test
~~~

[The tests](api-monitor/src/test/java/com/example/apimonitor/ApiPollingServiceTest.java) mock the target repository, HTTP responses and Kafka producer. They check that an empty cycle emits no events and that a failed request does not block the next target. They do not exercise a live broker or measure detection accuracy.

## Dashboard screenshots

<img width="1919" height="930" alt="API monitoring dashboard screenshot 1" src="https://github.com/user-attachments/assets/56cd76b5-5f60-41df-b9f4-f4a3b80020e6" />

<img width="593" height="723" alt="API monitoring dashboard screenshot 2" src="https://github.com/user-attachments/assets/66dd46b9-c1be-42d6-8efe-e97172a129c1" />

<img width="1225" height="776" alt="API monitoring dashboard screenshot 3" src="https://github.com/user-attachments/assets/479c78d0-f2f2-4f59-b5cf-406d902c58d5" />
