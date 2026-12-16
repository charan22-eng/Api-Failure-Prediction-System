package com.example.apimonitor;

import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestTemplate;

import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo;
import static org.springframework.test.web.client.response.MockRestResponseCreators.*;

@ExtendWith(MockitoExtension.class)
class ApiPollingServiceTest {
    @Mock KafkaTemplate<String, ApiLog> kafka;
    @Mock ApiTargetRepository targets;
    private ApiPollingService poller;
    private MockRestServiceServer http;

    @BeforeEach
    void setUp() {
        when(targets.count()).thenReturn(2L);
        poller = new ApiPollingService(kafka, targets);
        ReflectionTestUtils.setField(poller, "topic", "api-logs");
        RestTemplate client = (RestTemplate) ReflectionTestUtils.getField(poller, "restTemplate");
        http = MockRestServiceServer.bindTo(client).build();
    }

    @Test
    void noActiveTargetsProduceNoEvents() {
        when(targets.findByIsActiveTrue()).thenReturn(List.of());
        poller.pollApis();
        verifyNoInteractions(kafka);
        http.verify();
    }

    @Test
    void aFailedTargetDoesNotPreventTheNextMeasurement() {
        when(targets.findByIsActiveTrue()).thenReturn(List.of(
            new ApiTarget("https://example.test/orders", "orders", true),
            new ApiTarget("https://example.test/catalog", "catalog", true)));
        http.expect(requestTo("https://example.test/orders"))
            .andRespond(withStatus(HttpStatus.INTERNAL_SERVER_ERROR));
        http.expect(requestTo("https://example.test/catalog"))
            .andRespond(withSuccess("ok", MediaType.TEXT_PLAIN));

        poller.pollApis();

        http.verify();
        verify(kafka).send(eq("api-logs"), eq("orders"), argThat((ApiLog log) ->
            "orders".equals(log.getApi()) && log.getStatus() == 500));
        verify(kafka).send(eq("api-logs"), eq("catalog"), argThat((ApiLog log) ->
            "catalog".equals(log.getApi()) && log.getStatus() == 200
                && log.getResponse_time() >= 0 && log.getTimestamp() > 0));
        verifyNoMoreInteractions(kafka);
    }
}
