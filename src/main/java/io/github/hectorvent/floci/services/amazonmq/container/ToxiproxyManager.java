package io.github.hectorvent.floci.services.amazonmq.container;

import io.github.hectorvent.floci.config.EmulatorConfig;
import io.github.hectorvent.floci.core.common.docker.ContainerBuilder;
import io.github.hectorvent.floci.core.common.docker.ContainerDetector;
import io.github.hectorvent.floci.core.common.docker.ContainerLifecycleManager;
import io.github.hectorvent.floci.core.common.docker.ContainerLifecycleManager.ContainerInfo;
import io.github.hectorvent.floci.core.common.docker.ContainerLifecycleManager.EndpointInfo;
import io.github.hectorvent.floci.services.amazonmq.model.Broker;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

@ApplicationScoped
public class ToxiproxyManager {

    private static final Logger LOG = Logger.getLogger(ToxiproxyManager.class);

    static final String TOXIPROXY_IMAGE = "ghcr.io/shopify/toxiproxy:latest";
    static final int ADMIN_PORT = 8474;
    static final int EDGE_AMQP_PORT = 5672;
    static final int EDGE_AMQPS_PORT = 5671;
    static final int NODE_BASE_PORT = 16001;

    private final ContainerBuilder containerBuilder;
    private final ContainerLifecycleManager lifecycleManager;
    private final ContainerDetector containerDetector;
    private final EmulatorConfig config;

    @Inject
    public ToxiproxyManager(ContainerBuilder containerBuilder,
                            ContainerLifecycleManager lifecycleManager,
                            ContainerDetector containerDetector,
                            EmulatorConfig config) {
        this.containerBuilder = containerBuilder;
        this.lifecycleManager = lifecycleManager;
        this.containerDetector = containerDetector;
        this.config = config;
    }

    public EndpointInfo startProxy(Broker broker) {
        String brokerId = broker.getBrokerId();
        String name = "floci-mq-" + brokerId + "-toxiproxy";
        String hostname = "toxiproxy-" + brokerId;
        String network = "floci-mq-" + brokerId;

        lifecycleManager.removeIfExists(name);

        ContainerBuilder.Builder spec = containerBuilder.newContainer(TOXIPROXY_IMAGE)
                .withName(name)
                .withHostname(hostname)
                .withNetworkAliases(hostname)
                .withNetworkMode(network)
                .withLogRotation();

        boolean tlsEnabled = config.services().amazonmq().tlsEnabled();
        if (!containerDetector.isRunningInContainer()) {
            spec.withDynamicPort(EDGE_AMQP_PORT)
                .withDynamicPort(ADMIN_PORT)
                .withDynamicPort(NODE_BASE_PORT)
                .withDynamicPort(NODE_BASE_PORT + 1)
                .withDynamicPort(NODE_BASE_PORT + 2);
            if (tlsEnabled) {
                spec.withDynamicPort(EDGE_AMQPS_PORT);
            }
        } else {
            spec.withExposedPort(EDGE_AMQP_PORT)
                .withExposedPort(ADMIN_PORT)
                .withExposedPort(NODE_BASE_PORT)
                .withExposedPort(NODE_BASE_PORT + 1)
                .withExposedPort(NODE_BASE_PORT + 2);
            if (tlsEnabled) {
                spec.withExposedPort(EDGE_AMQPS_PORT);
            }
        }

        ContainerInfo info = lifecycleManager.createAndStart(spec.build());
        broker.setToxiproxyContainerId(info.containerId());
        LOG.infov("Toxiproxy container {0} started: containerId={1}", name, info.containerId());

        EndpointInfo adminEndpoint = info.getEndpoint(ADMIN_PORT);
        String adminUrl = "http://" + adminEndpoint.host() + ":" + adminEndpoint.port();

        waitForAdmin(adminUrl, 30);

        createToxiproxyProxy(adminUrl, "edge-amqp",
                "0.0.0.0:" + EDGE_AMQP_PORT, "haproxy-" + brokerId + ":" + EDGE_AMQP_PORT);
        if (tlsEnabled) {
            createToxiproxyProxy(adminUrl, "edge-amqps",
                    "0.0.0.0:" + EDGE_AMQPS_PORT, "haproxy-" + brokerId + ":" + EDGE_AMQPS_PORT);
        }
        createToxiproxyProxy(adminUrl, "node1-amqp",
                "0.0.0.0:" + NODE_BASE_PORT, "rabbit-" + brokerId + "-1:" + EDGE_AMQP_PORT);
        createToxiproxyProxy(adminUrl, "node2-amqp",
                "0.0.0.0:" + (NODE_BASE_PORT + 1), "rabbit-" + brokerId + "-2:" + EDGE_AMQP_PORT);
        createToxiproxyProxy(adminUrl, "node3-amqp",
                "0.0.0.0:" + (NODE_BASE_PORT + 2), "rabbit-" + brokerId + "-3:" + EDGE_AMQP_PORT);

        return info.getEndpoint(EDGE_AMQP_PORT);
    }

    public void stopProxy(Broker broker) {
        String id = broker.getToxiproxyContainerId();
        if (id != null) {
            lifecycleManager.stopAndRemove(id, null);
        }
    }

    public EndpointInfo getAdminEndpoint(Broker broker) {
        return lifecycleManager.resolveEndpoint(broker.getToxiproxyContainerId(), ADMIN_PORT);
    }

    public EndpointInfo getAmqpsEndpoint(Broker broker) {
        return lifecycleManager.resolveEndpoint(broker.getToxiproxyContainerId(), EDGE_AMQPS_PORT);
    }

    private void createToxiproxyProxy(String adminUrl, String name, String listen, String upstream) {
        String body = "{\"name\":\"" + name + "\",\"listen\":\"" + listen
                + "\",\"upstream\":\"" + upstream + "\",\"enabled\":true}";
        try (HttpClient client = HttpClient.newHttpClient()) {
            HttpRequest req = HttpRequest.newBuilder()
                    .uri(URI.create(adminUrl + "/proxies"))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(body))
                    .build();
            HttpResponse<String> resp = client.send(req, HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() != 201) {
                LOG.warnv("Toxiproxy proxy creation for {0} returned {1}: {2}",
                        name, resp.statusCode(), resp.body());
            }
        } catch (Exception e) {
            LOG.warnv("Failed to create Toxiproxy proxy {0}: {1}", name, e.getMessage());
        }
    }

    private void waitForAdmin(String adminUrl, int timeoutSeconds) {
        long deadline = System.currentTimeMillis() + (timeoutSeconds * 1000L);
        while (System.currentTimeMillis() < deadline) {
            try (HttpClient client = HttpClient.newHttpClient()) {
                HttpRequest req = HttpRequest.newBuilder()
                        .uri(URI.create(adminUrl + "/version"))
                        .GET()
                        .build();
                HttpResponse<Void> resp = client.send(req, HttpResponse.BodyHandlers.discarding());
                if (resp.statusCode() == 200) {
                    return;
                }
            } catch (Exception ignored) {
                // not ready yet
            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
        LOG.warnv("Toxiproxy admin API at {0} did not become ready within {1}s", adminUrl, timeoutSeconds);
    }
}
