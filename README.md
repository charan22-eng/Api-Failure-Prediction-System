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

- The [Java poller](api-monitor/src/main/java/com/example/apimonitor/ApiPollingService.java) runs four workers by default. It waits five seconds after each cycle. Configure `monitor.workers` (1–32), `monitor.connect-timeout-ms` (2000), `monitor.read-timeout-ms` (3000) and `monitor.delay-ms` (5000) through Spring configuration.
- HTTP responses preserve their actual status. Internal codes −1 and 0 distinguish socket timeouts and other request failures. Kafka send failures are counted and logged. The counter resets at restart and does not guarantee redelivery.
- The [latency model](ml-service/latency.py) learns separately for each target name. Use distinct names. It trains on 50 successful responses and retrains every 100 successful samples, retaining the most recent 1,000 per name. Up to 128 baselines stay in memory. Least recently used baselines restart their warmup after eviction.
- Failed requests trigger alerts without training the model. A slow successful response is scored against previous samples. Model state resets on restart.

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

## Observe the pipeline

Open [Grafana](http://localhost:3001/d/api-monitor) on the local Compose host. The provisioned dashboard uses the built-in Prometheus data source. It shows measurement rates by outcome, estimated p95 for successful probes, Kafka partition assignment and consumer retries. Allow several scrapes for rates to populate. [Prometheus](http://localhost:9090) scrapes [the metrics endpoint](http://localhost:8000/metrics) every five seconds. Metrics use a fixed set of outcome labels and exclude target names and URLs.

The [integration workflow](.github/workflows/integration.yml) uses an isolated Compose database and two local HTTP routes. The [check](deployment/check_pipeline.py) verifies that a 200 and a 404 reach MongoDB through the poller and Kafka, then checks the Prometheus sample and Grafana health endpoint. Run it only on a fresh stack. It adds two targets before starting the poller.

## Verify the poller

With Java 17 and Maven installed, run the same tests as [GitHub Actions](.github/workflows/api-monitor.yml).

~~~sh
mvn -f api-monitor/pom.xml test
~~~

[The tests](api-monitor/src/test/java/com/example/apimonitor/ApiPollingServiceTest.java) mock the target repository, HTTP responses and Kafka producer. They cover empty cycles, worker limits, HTTP errors, timeout classification and Kafka send failures. No live broker is required.

## Verify the latency model

With Python 3.10 or 3.11, run these commands from the repository root.

~~~sh
cd ml-service
python -m pip install "numpy<2" scikit-learn==1.4.0
python -m unittest test_latency -v
~~~

These tests cover error classification, target isolation, eviction and retraining after the history fills. They do not measure forecasting accuracy.

## How many alerts does the slowdown threshold suppress?

[Replay code](ml-service/evaluate.py) · [Counts by endpoint and scenario](ml-service/evaluation.json)

Run `python evaluate.py` from `ml-service` with the dependencies above. The replay scores 1,200 observations on the same chronological stream for three detectors. Seeds 17, 42 and 101 each start with 100 unscored samples per endpoint. Both endpoints (50 and 350 ms) see 10% Gaussian noise. Each detector scores before learning from the current sample.

| Detector | True alerts | False alerts | Missed slowdowns | Precision | Recall | False positive rate |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Default Isolation Forest with threshold | 296 | 4 | 136 | 98.67% | 68.52% | 0.52% |
| Rolling median + 3 scaled MAD only | 296 | 4 | 136 | 98.67% | 68.52% | 0.52% |
| Isolation Forest alone | 356 | 64 | 76 | 84.76% | 82.41% | 8.33% |

The threshold eliminated 60 false alerts and missed 60 additional slow observations. The simpler median absolute deviation (MAD) rule matched the default on this stream. These results provide no evidence of added detection benefit from the forest on this sample.

The default caught all 36 fourfold spikes and all 120 readings in sustained twofold slowdowns. It caught only 8 of 36 mild spikes and 132 of 240 drift readings. Each step of the ramp from 1.025× to 2× counts as a slowdown, including changes smaller than ordinary noise. Fast responses are negatives. The 432 positive labels count individual readings, so consecutive readings from one incident count separately.

HTTP 429, HTTP 503, timeout and transport errors are checked separately from latency. The replay measures synthetic observations and cannot estimate production incident prevalence or advance warning time. CI regenerates the results and compares them with the published JSON.

## Can the monitor skip unnecessary predictions?

The default rule alerts only when a reading crosses the rolling slowdown threshold and Isolation Forest also flags it. Checking the threshold first lets ordinary readings bypass prediction. Every successful reading still updates the bounded training history and the model still refits on the same schedule. The raw forest comparison continues to score fast readings.

In a [paired CI run](https://github.com/charan22-eng/Api-Failure-Prediction-System/actions/runs/50681196251), the two evaluation orders agreed on all 1,200 scored synthetic readings. The new order reduced total detector call time by **43.1%**. It did not improve p95 on this sample.

| Method | Total ms | Median µs | p95 µs | Max ms |
| --- | ---: | ---: | ---: | ---: |
| Forest first (previous) | 2,956.8 | 1,470.5 | 1,613.3 | 103.0 |
| Threshold first (current) | 1,681.9 | 56.5 | 1,616.3 | 101.6 |
| Rolling MAD reference | 51.4 | 42.4 | 60.9 | 0.09 |

Run `python cost.py` in `ml-service` to repeat the [measurement](ml-service/cost-results.json). The benchmark precomputes the same chronological inputs for all detectors, rotates call order and measures elapsed time around each call. It excludes warmup and includes scheduled refits during scoring. The rolling reference handles only successful probes on fixed targets. It has no locking, eviction or training. Its decisions also matched here. This single run on shared hardware does not measure API response time, Kafka throughput or production cost.

## How long does an alert take?

I grouped consecutive slow readings of the same scenario by target and seed. A first-reading alert has zero delay. Missed episodes are counted separately and excluded from delay statistics. Steps are observations per target, so elapsed time depends on the polling interval.

| Detector | Gradual slowdowns detected | Median delay in steps | Longest delay | Mild spikes missed |
| --- | ---: | ---: | ---: | ---: |
| Isolation Forest | 6/6 | 7.5 | 13 | 12/36 |
| Forest with slowdown threshold | 6/6 | 13 | 16 | 28/36 |
| Rolling MAD alone | 6/6 | 13 | 16 | 28/36 |

All three alerted on the first reading of all six sustained slowdowns and 36 fourfold spikes. The extra threshold reduced false alarms at the cost of slower drift detection. For this workload, the simpler rolling rule matches the combined detector on these measures and avoids training a model. Validate this choice on independent traffic before deployment.

Run `python delay.py` from `ml-service` with the test dependencies installed. [Recorded delays](ml-service/delay-results.json) · [CI run](https://github.com/charan22-eng/Api-Failure-Prediction-System/actions/runs/50679157448)

## Synthetic slowdown benchmark

Run `python benchmark.py` from `ml-service` after installing the dependencies above. Each scenario uses two targets with 50 ms and 350 ms baselines, Gaussian noise at 10% of each baseline and 100 warmup requests per target. The script injects 20 spikes into 400 scored observations. Both rules see identical samples in each scenario.

| Spike and seed | Alert rule | Spikes caught | False alerts | Precision | Recall |
| --- | --- | ---: | ---: | ---: | ---: |
| 4×, seed 42 | Isolation Forest alone | 20/20 | 28 | 41.7% | 100% |
| 4×, seed 42 | With slowdown threshold | 20/20 | 2 | 90.9% | 100% |
| 1.25×, seed 101 | Isolation Forest alone | 11/20 | 21 | 34.4% | 55% |
| 1.25×, seed 101 | With slowdown threshold | 4/20 | 0 | 100% | 20% |

The default rule requires a model outlier above the rolling median plus three scaled median absolute deviations, with a 1 ms floor on the scale. This reduces noise and misses subtle regressions. These Python 3.11 and scikit-learn 1.4.0 results describe the synthetic fixture only. HTTP failures, timeouts and transport errors always alert separately.

The dashboard reports degraded status while its consumer lacks a Kafka assignment. After a disconnect it retries every five seconds and starts at the latest offset. Samples during outages can be lost. The service accepts operator-provided URLs, so keep it on a trusted development network.

## Dashboard screenshots

<img width="1919" height="930" alt="API monitoring dashboard screenshot 1" src="https://github.com/user-attachments/assets/56cd76b5-5f60-41df-b9f4-f4a3b80020e6" />

<img width="593" height="723" alt="API monitoring dashboard screenshot 2" src="https://github.com/user-attachments/assets/66dd46b9-c1be-42d6-8efe-e97172a129c1" />

<img width="1225" height="776" alt="API monitoring dashboard screenshot 3" src="https://github.com/user-attachments/assets/479c78d0-f2f2-4f59-b5cf-406d902c58d5" />
