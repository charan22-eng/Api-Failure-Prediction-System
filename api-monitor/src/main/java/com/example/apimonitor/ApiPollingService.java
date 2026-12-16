package com.example.apimonitor;

import jakarta.annotation.PreDestroy;
import java.net.SocketTimeoutException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.web.client.*;

@Service
public class ApiPollingService {
    private static final Logger logger = LoggerFactory.getLogger(ApiPollingService.class);
    private final KafkaTemplate<String, ApiLog> kafkaTemplate;
    private final ApiTargetRepository targetRepository;
    private final RestTemplate restTemplate;
    private final ExecutorService workers;
    private final int parallelism;
    private final LongAdder deliveryFailures = new LongAdder();

    @Value("${kafka.topic.api-logs}")
    private String topic;

    @Autowired
    public ApiPollingService(KafkaTemplate<String, ApiLog> kafka, ApiTargetRepository targets,
            @Value("${monitor.workers:4}") int parallelism,
            @Value("${monitor.connect-timeout-ms:2000}") int connectMs,
            @Value("${monitor.read-timeout-ms:3000}") int readMs) {
        this(kafka, targets, parallelism, client(connectMs, readMs));
    }

    private static RestTemplate client(int connectMs, int readMs) {
        if (connectMs <= 0 || readMs <= 0) throw new IllegalArgumentException("Positive timeouts required");
        var factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(connectMs);
        factory.setReadTimeout(readMs);
        return new RestTemplate(factory);
    }

    ApiPollingService(KafkaTemplate<String, ApiLog> kafka, ApiTargetRepository targets,
                      int parallelism, RestTemplate client) {
        if (parallelism < 1 || parallelism > 32) throw new IllegalArgumentException("Use 1–32 workers");
        this.kafkaTemplate = kafka;
        this.targetRepository = targets;
        this.restTemplate = client;
        this.parallelism = parallelism;
        this.workers = Executors.newFixedThreadPool(parallelism);
        // Seed initial data if empty
        if (targetRepository.count() == 0) {
            targetRepository.save(new ApiTarget("https://api.github.com", "github", true));
            targetRepository.save(new ApiTarget("https://jsonplaceholder.typicode.com/posts", "jsonplaceholder", true));
            targetRepository.save(new ApiTarget("https://api.coindesk.com/v1/bpi/currentprice.json", "coindesk", true));
            logger.info("Seeded initial API targets into MongoDB");
        }
    }

    // One task per worker keeps the submission queue bounded even for large target lists.
    @Scheduled(fixedDelayString = "${monitor.delay-ms:5000}")
    public void pollApis() {
        List<ApiTarget> targets = targetRepository.findByIsActiveTrue();
        AtomicInteger next = new AtomicInteger();
        List<CompletableFuture<Void>> jobs = new ArrayList<>();
        for (int i = 0; i < Math.min(parallelism, targets.size()); i++) {
            jobs.add(CompletableFuture.runAsync(() -> {
                int index;
                while ((index = next.getAndIncrement()) < targets.size()) {
                    measure(targets.get(index));
                }
            }, workers));
        }
        CompletableFuture.allOf(jobs.toArray(CompletableFuture[]::new)).join();
    }

    private void measure(ApiTarget target) {
        String url = target.getUrl();
        String name = target.getName() != null ? target.getName() : getApiName(url);
        long start = System.nanoTime();
        int status;
        try {
            status = restTemplate.getForEntity(url, Void.class).getStatusCode().value();
        } catch (RestClientResponseException e) {
            status = e.getStatusCode().value();
        } catch (ResourceAccessException e) {
            status = e.getMostSpecificCause() instanceof SocketTimeoutException ? -1 : 0;
        } catch (RestClientException | IllegalArgumentException e) {
            status = 0;
        }
        long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        ApiLog event = new ApiLog(name, elapsed, status, System.currentTimeMillis());
        try {
            kafkaTemplate.send(topic, name, event).whenComplete((result, failure) -> {
                if (failure != null) recordFailure(failure);
            });
        } catch (RuntimeException e) {
            recordFailure(e);
        }
    }

    private void recordFailure(Throwable failure) {
        deliveryFailures.increment();
        logger.warn("Kafka delivery failed ({}), total failures={}",
                failure.getClass().getSimpleName(), deliveryFailures.sum());
    }

    long failedDeliveries() {
        return deliveryFailures.sum();
    }

    @PreDestroy
    void close() {
        workers.shutdown();
    }

    private String getApiName(String url) {
        try {
            return new java.net.URL(url).getHost().replaceFirst("^www\\.", "");
        } catch (java.net.MalformedURLException e) {
            return "unknown";
        }
    }
}
