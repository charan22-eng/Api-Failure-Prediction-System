package com.example.apimonitor;

import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import static org.junit.jupiter.api.Assertions.*;
import org.springframework.http.ResponseEntity;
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
        RestTemplate client = new RestTemplate();
        poller = new ApiPollingService(kafka, targets, 1, client);
        lenient().when(kafka.send(anyString(), anyString(), any(ApiLog.class)))
                .thenReturn(CompletableFuture.completedFuture(null));
        ReflectionTestUtils.setField(poller, "topic", "api-logs");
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

    @AfterEach
    void close() {
        poller.close();
    }

    @Test
    void preservesStatusAndDistinguishesTimeoutFromTransportFailure() {
        String url = "https://example.test/api";
        ApiTarget target = new ApiTarget(url, "api", true);
        when(targets.findByIsActiveTrue()).thenReturn(List.of(target, target, target));
        http.expect(requestTo(url)).andRespond(withStatus(HttpStatus.TOO_MANY_REQUESTS));
        http.expect(requestTo(url)).andRespond(withException(new java.net.SocketTimeoutException()));
        http.expect(requestTo(url)).andRespond(withException(new java.net.ConnectException()));
        poller.pollApis();
        http.verify();
        for (int status : List.of(429, -1, 0)) {
            verify(kafka).send(eq("api-logs"), eq("api"), argThat((ApiLog log) -> log.getStatus() == status));
        }
        assertEquals(0, poller.failedDeliveries());
    }

    @Test
    void recordsImmediateAndAsyncKafkaFailuresWithoutStopping() {
        String url = "https://example.test/api";
        ApiTarget target = new ApiTarget(url, "api", true);
        when(targets.findByIsActiveTrue()).thenReturn(List.of(target, target, target));
        http.expect(org.springframework.test.web.client.ExpectedCount.times(3), requestTo(url))
                .andRespond(withSuccess());
        when(kafka.send(eq("api-logs"), eq("api"), any(ApiLog.class)))
                .thenThrow(new IllegalStateException())
                .thenReturn(CompletableFuture.failedFuture(new TimeoutException()))
                .thenReturn(CompletableFuture.completedFuture(null));
        poller.pollApis();
        http.verify();
        verify(kafka, times(3)).send(eq("api-logs"), eq("api"), any(ApiLog.class));
        assertEquals(2, poller.failedDeliveries());
    }

    @Test
    void runsTwoWorkersAndBoundsConcurrentRequests() {
        poller.close();
        RestTemplate client = mock(RestTemplate.class);
        poller = new ApiPollingService(kafka, targets, 2, client);
        ReflectionTestUtils.setField(poller, "topic", "api-logs");
        ApiTarget target = new ApiTarget("https://example.test/api", "api", true);
        when(targets.findByIsActiveTrue()).thenReturn(java.util.Collections.nCopies(8, target));
        CountDownLatch firstPair = new CountDownLatch(2);
        AtomicInteger active = new AtomicInteger();
        AtomicInteger peak = new AtomicInteger();
        when(client.getForEntity(anyString(), eq(Void.class))).thenAnswer(invocation -> {
            peak.accumulateAndGet(active.incrementAndGet(), Math::max);
            firstPair.countDown();
            assertTrue(firstPair.await(5, TimeUnit.SECONDS));
            active.decrementAndGet();
            return ResponseEntity.ok().build();
        });
        poller.pollApis();
        assertEquals(2, peak.get());
        verify(kafka, times(8)).send(eq("api-logs"), eq("api"), any(ApiLog.class));
    }
}
