package io.github.hectorvent.floci.services.amazonmq.metrics;

import io.github.hectorvent.floci.config.EmulatorConfig;
import io.github.hectorvent.floci.services.amazonmq.AmazonMqService;
import io.github.hectorvent.floci.services.amazonmq.model.Broker;
import io.github.hectorvent.floci.services.amazonmq.model.BrokerInstance;
import io.github.hectorvent.floci.services.amazonmq.model.BrokerState;
import io.github.hectorvent.floci.services.amazonmq.model.MqUser;
import io.github.hectorvent.floci.services.cloudwatch.metrics.CloudWatchMetricsService;
import io.github.hectorvent.floci.services.cloudwatch.metrics.model.MetricDatum;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class AmazonMqMetricsCollectorTest {

    private AmazonMqService amazonMqService;
    private CloudWatchMetricsService cloudWatchMetricsService;
    private EmulatorConfig config;
    private AmazonMqMetricsCollector collector;

    @BeforeEach
    void setUp() {
        amazonMqService = mock(AmazonMqService.class);
        cloudWatchMetricsService = mock(CloudWatchMetricsService.class);
        config = mock(EmulatorConfig.class);

        var services = mock(EmulatorConfig.ServicesConfig.class);
        var mqCfg = mock(EmulatorConfig.AmazonMqServiceConfig.class);
        when(config.services()).thenReturn(services);
        when(services.amazonmq()).thenReturn(mqCfg);
        when(mqCfg.mock()).thenReturn(false);
        when(mqCfg.metricsEnabled()).thenReturn(true);
        when(mqCfg.metricsIntervalSeconds()).thenReturn(60);
        when(config.defaultRegion()).thenReturn("us-east-1");

        collector = new AmazonMqMetricsCollector(amazonMqService, cloudWatchMetricsService, config);
    }

    private Broker runningClusterBroker(String name) {
        Broker b = new Broker("b-1", "arn:aws:mq:us-east-1:000000000000:broker:" + name + ":b-1",
                name, "RABBITMQ", "3.13", "CLUSTER_MULTI_AZ", "mq.m5.large");
        b.setBrokerState(BrokerState.RUNNING);
        b.setUsers(List.of(new MqUser("admin", "AdminPass123!", true, null)));
        b.setBrokerInstances(List.of(
                new BrokerInstance("http://localhost:15672", List.of("amqp://localhost:5672"), "127.0.0.1")));
        return b;
    }

    @Test
    void skipsNonRunningBrokers() {
        Broker b = runningClusterBroker("test");
        b.setBrokerState(BrokerState.CREATION_IN_PROGRESS);
        when(amazonMqService.listBrokers()).thenReturn(List.of(b));

        collector.collect();

        verifyNoInteractions(cloudWatchMetricsService);
    }

    @Test
    void skipsMockMode() {
        when(config.services().amazonmq().mock()).thenReturn(true);
        Broker b = runningClusterBroker("test");
        when(amazonMqService.listBrokers()).thenReturn(List.of(b));

        collector.collect();

        verifyNoInteractions(cloudWatchMetricsService);
    }

    @Test
    void skipsNonClusterBrokers() {
        Broker b = runningClusterBroker("test");
        b.setDeploymentMode("SINGLE_INSTANCE");
        when(amazonMqService.listBrokers()).thenReturn(List.of(b));

        collector.collect();

        verifyNoInteractions(cloudWatchMetricsService);
    }

    @Test
    void skipsWhenCredentialsUnavailable() {
        // Password is @JsonIgnore so it's null after reload from storage
        Broker b = runningClusterBroker("test");
        b.getUsers().get(0).setPassword(null);
        when(amazonMqService.listBrokers()).thenReturn(List.of(b));

        collector.collect();

        verifyNoInteractions(cloudWatchMetricsService);
    }

    @Test
    void handlesUnreachableManagementApiGracefully() {
        // management API is at some unreachable host; collect() should not throw
        Broker b = runningClusterBroker("test");
        b.setBrokerInstances(List.of(
                new BrokerInstance("http://127.0.0.2:15672", List.of(), "127.0.0.2")));
        when(amazonMqService.listBrokers()).thenReturn(List.of(b));

        assertDoesNotThrow(() -> collector.collect());
        verifyNoInteractions(cloudWatchMetricsService);
    }

    @Test
    void publishesCorrectNamespaceAndDimensions() throws Exception {
        // Stand up a tiny HTTP server stub using com.sun.net.httpserver -- available in the JDK
        var server = com.sun.net.httpserver.HttpServer.create(
                new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        String overviewBody = """
                {"queue_totals":{"messages":5,"messages_ready":3,"messages_unacknowledged":2},
                 "object_totals":{"connections":1,"consumers":2,"queues":4,"channels":1},
                 "message_stats":{"publish":10,"ack":8}}
                """;
        server.createContext("/api/overview", ex -> {
            byte[] body = overviewBody.getBytes();
            ex.sendResponseHeaders(200, body.length);
            ex.getResponseBody().write(body);
            ex.close();
        });
        server.start();
        try {
            int port = server.getAddress().getPort();
            Broker b = runningClusterBroker("orders");
            b.setBrokerInstances(List.of(
                    new BrokerInstance("http://127.0.0.1:" + port, List.of(), "127.0.0.1")));
            when(amazonMqService.listBrokers()).thenReturn(List.of(b));

            collector.collect();

            @SuppressWarnings("unchecked")
            ArgumentCaptor<List<MetricDatum>> captor = ArgumentCaptor.forClass(List.class);
            verify(cloudWatchMetricsService).putMetricData(eq("AWS/AmazonMQ"), captor.capture(), eq("us-east-1"));

            List<MetricDatum> datums = captor.getValue();
            assertEquals(8, datums.size());

            // All datums carry the Broker dimension
            for (MetricDatum d : datums) {
                assertEquals(1, d.getDimensions().size());
                assertEquals("Broker", d.getDimensions().get(0).name());
                assertEquals("orders", d.getDimensions().get(0).value());
            }

            MetricDatum msgCount = datums.stream()
                    .filter(d -> "MessageCount".equals(d.getMetricName()))
                    .findFirst().orElseThrow();
            assertEquals(5.0, msgCount.getValue());

            MetricDatum publish = datums.stream()
                    .filter(d -> "PublishRate".equals(d.getMetricName()))
                    .findFirst().orElseThrow();
            assertEquals(10.0, publish.getValue());
        } finally {
            server.stop(0);
        }
    }
}
