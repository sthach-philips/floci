package io.github.hectorvent.floci.services.amazonmq.metrics;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.hectorvent.floci.config.EmulatorConfig;
import io.github.hectorvent.floci.services.amazonmq.AmazonMqService;
import io.github.hectorvent.floci.services.amazonmq.model.Broker;
import io.github.hectorvent.floci.services.amazonmq.model.BrokerInstance;
import io.github.hectorvent.floci.services.amazonmq.model.BrokerState;
import io.github.hectorvent.floci.services.cloudwatch.metrics.CloudWatchMetricsService;
import io.github.hectorvent.floci.services.cloudwatch.metrics.model.Dimension;
import io.github.hectorvent.floci.services.cloudwatch.metrics.model.MetricDatum;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

@ApplicationScoped
public class AmazonMqMetricsCollector {

    private static final Logger LOG = Logger.getLogger(AmazonMqMetricsCollector.class);
    private static final String NAMESPACE = "AWS/AmazonMQ";
    private static final String DEPLOYMENT_CLUSTER = "CLUSTER_MULTI_AZ";

    private final AmazonMqService amazonMqService;
    private final CloudWatchMetricsService cloudWatchMetricsService;
    private final EmulatorConfig config;
    private final ObjectMapper mapper = new ObjectMapper();
    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();
    // ponytail: single-thread scheduler matches existing AmazonMqService poller pattern
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

    @Inject
    public AmazonMqMetricsCollector(AmazonMqService amazonMqService,
                                    CloudWatchMetricsService cloudWatchMetricsService,
                                    EmulatorConfig config) {
        this.amazonMqService = amazonMqService;
        this.cloudWatchMetricsService = cloudWatchMetricsService;
        this.config = config;
    }

    @PostConstruct
    public void start() {
        EmulatorConfig.AmazonMqServiceConfig mqCfg = config.services().amazonmq();
        if (!mqCfg.metricsEnabled()) {
            return;
        }
        int interval = mqCfg.metricsIntervalSeconds();
        scheduler.scheduleAtFixedRate(this::collect, interval, interval, TimeUnit.SECONDS);
        LOG.infov("AmazonMQ metrics collector started (interval={0}s)", interval);
    }

    @PreDestroy
    public void stop() {
        scheduler.shutdown();
    }

    void collect() {
        if (config.services().amazonmq().mock()) {
            return;
        }
        String region = config.defaultRegion();
        for (Broker broker : amazonMqService.listBrokers()) {
            if (broker.getBrokerState() != BrokerState.RUNNING) {
                continue;
            }
            if (!DEPLOYMENT_CLUSTER.equals(broker.getDeploymentMode())) {
                continue;
            }
            try {
                collectBroker(broker, region);
            } catch (Exception e) {
                LOG.warnv("Failed to collect metrics for broker {0}: {1}",
                        broker.getBrokerName(), e.getMessage());
            }
        }
    }

    private void collectBroker(Broker broker, String region) throws Exception {
        List<BrokerInstance> instances = broker.getBrokerInstances();
        if (instances == null || instances.isEmpty()) {
            return;
        }

        String user = null;
        String pass = null;
        if (broker.getUsers() != null && !broker.getUsers().isEmpty()) {
            var admin = broker.getUsers().get(0);
            user = admin.getUsername();
            pass = admin.getPassword();
        }
        // Password is @JsonIgnore -- null after a restart-from-storage. Skip rather than fail.
        if (user == null || pass == null) {
            LOG.debugv("Skipping metrics for broker {0}: credentials unavailable (broker reloaded from storage)",
                    broker.getBrokerName());
            return;
        }

        String auth = Base64.getEncoder().encodeToString((user + ":" + pass).getBytes());
        String overviewJson = null;
        for (BrokerInstance inst : instances) {
            String url = inst.getConsoleURL();
            if (url == null || url.isBlank()) {
                continue;
            }
            try {
                HttpRequest req = HttpRequest.newBuilder()
                        .uri(URI.create(url + "/api/overview"))
                        .header("Authorization", "Basic " + auth)
                        .timeout(Duration.ofSeconds(5))
                        .GET()
                        .build();
                HttpResponse<String> resp = http.send(req, HttpResponse.BodyHandlers.ofString());
                if (resp.statusCode() == 200) {
                    overviewJson = resp.body();
                    break;
                }
            } catch (Exception e) {
                LOG.debugv("Instance {0} unreachable: {1}", url, e.getMessage());
            }
        }

        if (overviewJson == null) {
            LOG.warnv("No reachable instance for broker {0}", broker.getBrokerName());
            return;
        }

        JsonNode root = mapper.readTree(overviewJson);
        List<Dimension> dims = List.of(new Dimension("Broker", broker.getBrokerName()));
        List<MetricDatum> datums = new ArrayList<>();

        JsonNode qt = root.path("queue_totals");
        addDatum(datums, "MessageCount",                qt.path("messages").asDouble(0),            dims);
        addDatum(datums, "MessageReadyCount",           qt.path("messages_ready").asDouble(0),      dims);
        addDatum(datums, "MessageUnacknowledgedCount",  qt.path("messages_unacknowledged").asDouble(0), dims);

        JsonNode ot = root.path("object_totals");
        addDatum(datums, "ConnectionCount",  ot.path("connections").asDouble(0), dims);
        addDatum(datums, "ConsumerCount",    ot.path("consumers").asDouble(0),   dims);
        addDatum(datums, "QueueCount",       ot.path("queues").asDouble(0),      dims);

        JsonNode ms = root.path("message_stats");
        addDatum(datums, "PublishRate",  ms.path("publish").asDouble(0), dims);
        addDatum(datums, "AckRate",      ms.path("ack").asDouble(0),     dims);

        cloudWatchMetricsService.putMetricData(NAMESPACE, datums, region);
        LOG.debugv("Published {0} metrics for broker {1}", datums.size(), broker.getBrokerName());
    }

    private static void addDatum(List<MetricDatum> datums, String name, double value,
                                 List<Dimension> dims) {
        MetricDatum d = new MetricDatum();
        d.setMetricName(name);
        d.setValue(value);
        d.setDimensions(dims);
        d.setUnit("Count");
        datums.add(d);
    }
}
