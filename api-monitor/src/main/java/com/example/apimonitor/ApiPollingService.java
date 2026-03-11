package com.example.apimonitor;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;

import java.time.Instant;
import java.util.List;

@Service
public class ApiPollingService {

    private static final Logger logger = LoggerFactory.getLogger(ApiPollingService.class);

    private final KafkaTemplate<String, ApiLog> kafkaTemplate;
    private final RestTemplate restTemplate;

    @Value("${kafka.topic.api-logs}")
    private String topic;

    @Value("${apis.to.monitor:https://api.github.com,https://jsonplaceholder.typicode.com/posts,https://api.coindesk.com/v1/bpi/currentprice.json}")
    private String apisToMonitorConfig;

    private String[] getApisToMonitor() {
        return apisToMonitorConfig.split(",");
    }

    private final ApiTargetRepository targetRepository;

    public ApiPollingService(KafkaTemplate<String, ApiLog> kafkaTemplate, ApiTargetRepository targetRepository) {
        this.kafkaTemplate = kafkaTemplate;
        this.targetRepository = targetRepository;
        this.restTemplate = new RestTemplate();
        
        // Seed initial data if empty
        if (targetRepository.count() == 0) {
            targetRepository.save(new ApiTarget("https://api.github.com", "github", true));
            targetRepository.save(new ApiTarget("https://jsonplaceholder.typicode.com/posts", "jsonplaceholder", true));
            targetRepository.save(new ApiTarget("https://api.coindesk.com/v1/bpi/currentprice.json", "coindesk", true));
            logger.info("Seeded initial API targets into MongoDB");
        }
    }

    @Scheduled(fixedRate = 5000)
    public void pollApis() {
        List<ApiTarget> activeTargets = targetRepository.findByIsActiveTrue();
        
        for (ApiTarget target : activeTargets) {
            String apiUrl = target.getUrl();
            String apiName = target.getName() != null ? target.getName() : getApiName(apiUrl);
            long startTime = System.currentTimeMillis();
            int statusCode = 500; // Default to 500 on failure

            try {
                ResponseEntity<String> response = restTemplate.getForEntity(apiUrl, String.class);
                statusCode = response.getStatusCode().value();
            } catch (Exception e) {
                logger.error("Error fetching API {}: {}", apiUrl, e.getMessage());
                // Leave statusCode as 500 if an exception occurs
            }

            long responseTime = System.currentTimeMillis() - startTime;
            long timestamp = Instant.now().toEpochMilli();

            ApiLog log = new ApiLog(apiName, responseTime, statusCode, timestamp);
            
            // Generate structured log to console
            logger.info("{}", String.format("{\"api\": \"%s\", \"response_time\": %d, \"status\": %d, \"timestamp\": %d}",
                    log.getApi(), log.getResponse_time(), log.getStatus(), log.getTimestamp()));

            // Send to Kafka
            kafkaTemplate.send(topic, log.getApi(), log);
        }
    }

    private String getApiName(String url) {
        if (url.contains("github.com")) return "github";
        if (url.contains("jsonplaceholder")) return "jsonplaceholder";
        if (url.contains("coindesk.com")) return "coindesk";
        
        // Extract a better name for custom APIs
        try {
            java.net.URL parsed = new java.net.URL(url);
            String host = parsed.getHost();
            // remove www. if present
            return host.startsWith("www.") ? host.substring(4) : host;
        } catch(Exception e) {
            return "unknown";
        }
    }
}
