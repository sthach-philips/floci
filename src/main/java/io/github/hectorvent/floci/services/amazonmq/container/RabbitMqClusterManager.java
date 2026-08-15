package io.github.hectorvent.floci.services.amazonmq.container;

import io.github.hectorvent.floci.config.EmulatorConfig;
import io.github.hectorvent.floci.core.common.RegionResolver;
import io.github.hectorvent.floci.core.common.docker.ContainerBuilder;
import io.github.hectorvent.floci.core.common.docker.ContainerDetector;
import io.github.hectorvent.floci.core.common.docker.ContainerLifecycleManager;
import io.github.hectorvent.floci.core.common.docker.ContainerLifecycleManager.ContainerInfo;
import io.github.hectorvent.floci.core.common.docker.ContainerLifecycleManager.EndpointInfo;
import io.github.hectorvent.floci.core.common.docker.ContainerLifecycleManager.ExecResult;
import io.github.hectorvent.floci.core.common.docker.ContainerLogStreamer;
import io.github.hectorvent.floci.core.common.docker.ContainerSpec;
import io.github.hectorvent.floci.core.common.docker.ContainerStorageHelper;
import io.github.hectorvent.floci.services.amazonmq.model.Broker;
import io.github.hectorvent.floci.services.amazonmq.model.BrokerInstance;
import io.github.hectorvent.floci.services.amazonmq.model.MqUser;
import io.github.hectorvent.floci.services.amazonmq.tls.AmazonMqCertificateManager;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

import java.io.Closeable;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Provisions a 3-node RabbitMQ cluster behind an AmazonMQ broker.
 * Each node runs in the same dedicated Docker network; nodes 2 and 3
 * join node 1 via {@code rabbitmqctl join_cluster}.
 */
@ApplicationScoped
public class RabbitMqClusterManager {

    private static final Logger LOG = Logger.getLogger(RabbitMqClusterManager.class);
    private static final int AMQP_PORT = 5672;
    private static final int AMQPS_PORT = 5671;
    private static final int MGMT_PORT = 15672;
    private static final int NODE_COUNT = 3;
    private static final String SSL_CONTAINER_DIR = "/etc/rabbitmq/ssl";

    private final ContainerBuilder containerBuilder;
    private final ContainerLifecycleManager lifecycleManager;
    private final ContainerLogStreamer logStreamer;
    private final ContainerDetector containerDetector;
    private final EmulatorConfig config;
    private final RegionResolver regionResolver;
    private final AmazonMqCertificateManager certManager;
    // brokerId -> list of node container IDs, populated by startCluster and adoptCluster
    private final Map<String, List<String>> runningContainerIds = new ConcurrentHashMap<>();

    @Inject
    public RabbitMqClusterManager(ContainerBuilder containerBuilder,
                                  ContainerLifecycleManager lifecycleManager,
                                  ContainerLogStreamer logStreamer,
                                  ContainerDetector containerDetector,
                                  EmulatorConfig config,
                                  RegionResolver regionResolver,
                                  AmazonMqCertificateManager certManager) {
        this.containerBuilder = containerBuilder;
        this.lifecycleManager = lifecycleManager;
        this.logStreamer = logStreamer;
        this.containerDetector = containerDetector;
        this.config = config;
        this.regionResolver = regionResolver;
        this.certManager = certManager;
    }

    public void startCluster(Broker broker) {
        String brokerId = broker.getBrokerId();
        String image = resolveImage(broker.getEngineVersion());
        String networkName = "floci-mq-" + brokerId;
        String erlangCookie = UUID.randomUUID().toString().replace("-", "").toUpperCase();
        broker.setErlangCookie(erlangCookie);

        LOG.infov("Starting RabbitMQ cluster for broker {0} using image {1}", brokerId, image);

        // Generate TLS cert before starting containers so it's ready to bind-mount.
        boolean tlsEnabled = config.services().amazonmq().tlsEnabled();
        String certHostDir = null;
        if (tlsEnabled) {
            certManager.generateBrokerCertificate(broker);
            certHostDir = certManager.getCertDir(brokerId).toAbsolutePath().toString();
        }

        String networkId = lifecycleManager.createNetwork(networkName);
        broker.setClusterNetworkId(networkId);

        MqUser admin = broker.getUsers().isEmpty() ? null : broker.getUsers().get(0);
        if (admin != null && admin.getPassword() == null) {
            throw new IllegalStateException("Admin password unavailable for broker "
                    + brokerId + " (secrets are not persisted); cannot provision cluster");
        }

        List<String> containerIds = new ArrayList<>(NODE_COUNT);
        List<String> volumeIds = new ArrayList<>(NODE_COUNT);
        List<ContainerInfo> infos = new ArrayList<>(NODE_COUNT);

        String node1MgmtUrl = null;

        try {
        for (int i = 1; i <= NODE_COUNT; i++) {
            String name = "floci-mq-" + brokerId + "-" + i;
            String hostname = "rabbit-" + brokerId + "-" + i;

            // Remove stale container from a previous run.
            lifecycleManager.removeIfExists(name);

            ContainerBuilder.Builder specBuilder = containerBuilder.newContainer(image)
                    .withName(name)
                    .withHostname(hostname)
                    .withNetworkAliases(hostname)
                    .withNetworkMode(networkName)
                    .withEnv("RABBITMQ_ERLANG_COOKIE", erlangCookie)
                    .withLogRotation();

            if (admin != null) {
                specBuilder.withEnv("RABBITMQ_DEFAULT_USER", admin.getUsername());
                specBuilder.withEnv("RABBITMQ_DEFAULT_PASS", admin.getPassword());
            }

            if (tlsEnabled && certHostDir != null) {
                specBuilder
                        .withBind(certHostDir, SSL_CONTAINER_DIR)
                        .withEnv("RABBITMQ_SSL_CERTFILE", SSL_CONTAINER_DIR + "/cert.pem")
                        .withEnv("RABBITMQ_SSL_KEYFILE", SSL_CONTAINER_DIR + "/key.pem")
                        .withEnv("RABBITMQ_SSL_CACERTFILE", SSL_CONTAINER_DIR + "/cert.pem");
            }

            if (!containerDetector.isRunningInContainer()) {
                specBuilder.withDynamicPort(AMQP_PORT).withDynamicPort(MGMT_PORT);
                if (tlsEnabled) {
                    specBuilder.withDynamicPort(AMQPS_PORT);
                }
            } else {
                specBuilder.withExposedPort(AMQP_PORT).withExposedPort(MGMT_PORT);
                if (tlsEnabled) {
                    specBuilder.withExposedPort(AMQPS_PORT);
                }
            }

            // ponytail: fallbackId uses node index so each node gets its own volume
            String volumeFallback = brokerId + "-" + i;
            if (ContainerStorageHelper.isNamedVolumeMode(config)) {
                String volumeName = ContainerStorageHelper.resourceName(config, "amazonmq", null, volumeFallback);
                lifecycleManager.ensureVolume(volumeName);
                specBuilder.withNamedVolume(volumeName, "/var/lib/rabbitmq");
                volumeIds.add(volumeName);
            } else {
                String hostDataPath = ContainerStorageHelper.hostResourcePath(config, "amazonmq", volumeFallback)
                        .toAbsolutePath().toString();
                if (!containerDetector.isRunningInContainer()) {
                    ContainerStorageHelper.ensureHostDir(hostDataPath);
                }
                specBuilder.withBind(hostDataPath, "/var/lib/rabbitmq");
                volumeIds.add(null);
            }

            ContainerSpec spec = specBuilder.build();
            ContainerInfo info;
            try {
                info = lifecycleManager.createAndStart(spec);
            } catch (RuntimeException e) {
                lifecycleManager.removeIfExists(name);
                throw e;
            }
            containerIds.add(info.containerId());
            infos.add(info);
            LOG.infov("RabbitMQ cluster node {0} started: containerId={1}", name, info.containerId());
        }

        broker.setContainerIds(containerIds);
        broker.setVolumeIds(volumeIds);
        runningContainerIds.put(broker.getBrokerId(), containerIds);

        // Wait for node 1 management API before forming the cluster.
        EndpointInfo node1Mgmt = infos.get(0).getEndpoint(MGMT_PORT);
        node1MgmtUrl = "http://" + node1Mgmt.host() + ":" + node1Mgmt.port();
        String node1Hostname = "rabbit-" + brokerId + "-1";

        LOG.infov("Waiting for RabbitMQ node 1 management API at {0}", node1MgmtUrl);
        waitForNode(node1MgmtUrl, 120);

        // Join nodes 2 and 3 to node 1.
        for (int i = 1; i < NODE_COUNT; i++) {
            String containerId = containerIds.get(i);
            LOG.infov("Joining node {0} (container {1}) to cluster via {2}",
                    i + 1, containerId, node1Hostname);

            exec(containerId, "rabbitmqctl", "stop_app");
            ExecResult join = exec(containerId, "rabbitmqctl", "join_cluster", "rabbit@" + node1Hostname);
            if (!join.success()) {
                LOG.warnv("join_cluster on node {0} exited {1}: {2}", i + 1, join.exitCode(), join.output());
            }
            exec(containerId, "rabbitmqctl", "start_app");
        }
        // Apply HA mirroring policy via node 1 management API.
        if (admin != null) {
            boolean applied = applyHaPolicy(node1MgmtUrl, admin.getUsername(), admin.getPassword());
            if (!applied) {
                LOG.warnv("Failed to apply HA mirroring policy on broker {0}", brokerId);
            }
        }

        // Build BrokerInstances.
        List<BrokerInstance> instances = new ArrayList<>(NODE_COUNT);
        for (int i = 0; i < NODE_COUNT; i++) {
            ContainerInfo info = infos.get(i);
            EndpointInfo amqp = info.getEndpoint(AMQP_PORT);
            EndpointInfo mgmt = info.getEndpoint(MGMT_PORT);
            instances.add(new BrokerInstance(
                    "http://" + mgmt.host() + ":" + mgmt.port(),
                    List.of("amqp://" + amqp.host() + ":" + amqp.port()),
                    amqp.host()));
        }
        broker.setBrokerInstances(instances);

        // Attach log streams for all nodes.
        String region = regionResolver.getDefaultRegion();
        for (int i = 0; i < NODE_COUNT; i++) {
            String containerId = containerIds.get(i);
            String shortId = containerId.length() >= 8 ? containerId.substring(0, 8) : containerId;
            String logGroup = "/aws/amazonmq/broker/" + brokerId;
            String logStream = logStreamer.generateLogStreamName(shortId);
            logStreamer.attach(containerId, logGroup, logStream, region, "amazonmq:" + brokerId + ":node" + (i + 1));
        }
        } catch (RuntimeException e) {
            LOG.warnv("startCluster failed for broker {0}; cleaning up {1} started container(s)",
                    brokerId, containerIds.size());
            for (String id : containerIds) {
                try {
                    lifecycleManager.stopAndRemove(id, null);
                } catch (Exception ex) {
                    LOG.warnv("Cleanup stopAndRemove {0} failed: {1}", id, ex.getMessage());
                }
            }
            lifecycleManager.removeNetwork(networkName);
            throw e;
        }

        LOG.infov("RabbitMQ cluster for broker {0} started with {1} nodes", brokerId, NODE_COUNT);
    }

    /**
     * Re-adopts a cluster broker's containers after an emulator restart.
     * Looks up each node by its deterministic name (floci-mq-{brokerId}-{n}),
     * re-resolves endpoints, and re-attaches log streams.
     * Returns true if all nodes were found and adopted, false if any were missing.
     */
    public boolean adoptCluster(Broker broker) {
        String brokerId = broker.getBrokerId();
        List<String> adoptedIds = new ArrayList<>(NODE_COUNT);
        List<BrokerInstance> instances = new ArrayList<>(NODE_COUNT);
        String region = regionResolver.getDefaultRegion();

        for (int i = 1; i <= NODE_COUNT; i++) {
            String name = "floci-mq-" + brokerId + "-" + i;
            var existing = lifecycleManager.findByName(name);
            if (existing.isEmpty()) {
                LOG.warnv("Cluster node {0} not found during adoption of broker {1}", name, brokerId);
                return false;
            }
            String containerId = existing.get().getId();
            List<Integer> adoptPorts = config.services().amazonmq().tlsEnabled()
                    ? List.of(AMQP_PORT, AMQPS_PORT, MGMT_PORT)
                    : List.of(AMQP_PORT, MGMT_PORT);
            ContainerInfo info = lifecycleManager.adopt(containerId, adoptPorts);
            adoptedIds.add(info.containerId());

            EndpointInfo amqp = info.getEndpoint(AMQP_PORT);
            EndpointInfo mgmt = info.getEndpoint(MGMT_PORT);
            instances.add(new BrokerInstance(
                    "http://" + mgmt.host() + ":" + mgmt.port(),
                    List.of("amqp://" + amqp.host() + ":" + amqp.port()),
                    amqp.host()));

            String shortId = containerId.length() >= 8 ? containerId.substring(0, 8) : containerId;
            String logGroup = "/aws/amazonmq/broker/" + brokerId;
            String logStream = logStreamer.generateLogStreamName(shortId);
            logStreamer.attach(containerId, logGroup, logStream, region, "amazonmq:" + brokerId + ":node" + i);

            LOG.infov("Adopted cluster node {0} (container {1}) for broker {2}", i, containerId, brokerId);
        }

        broker.setContainerIds(adoptedIds);
        broker.setBrokerInstances(instances);
        runningContainerIds.put(brokerId, adoptedIds);
        return true;
    }

    /**
     * Stops and removes every running cluster container. Wired into
     * {@code EmulatorLifecycle.onStop()} alongside the other container managers.
     */
    public void stopAll() {
        if (!runningContainerIds.isEmpty()) {
            LOG.infov("Stopping RabbitMQ cluster containers for {0} broker(s) on shutdown",
                    runningContainerIds.size());
        }
        for (String brokerId : new ArrayList<>(runningContainerIds.keySet())) {
            List<String> ids = runningContainerIds.remove(brokerId);
            if (ids == null) {
                continue;
            }
            for (String containerId : ids) {
                if (containerId != null) {
                    lifecycleManager.stopAndRemove(containerId, null);
                }
            }
        }
    }

    public void stopCluster(Broker broker) {
        runningContainerIds.remove(broker.getBrokerId());
        List<String> ids = broker.getContainerIds();
        if (ids != null) {
            for (String containerId : ids) {
                if (containerId != null) {
                    lifecycleManager.stopAndRemove(containerId, null);
                }
            }
        } else {
            // Containers may not have IDs if they were never adopted on this run.
            // Fall back to name-based removal so DeleteBroker still cleans up.
            for (int i = 1; i <= NODE_COUNT; i++) {
                lifecycleManager.removeIfExists("floci-mq-" + broker.getBrokerId() + "-" + i);
            }
        }
        lifecycleManager.removeNetwork("floci-mq-" + broker.getBrokerId());
    }

    public void removeClusterStorage(Broker broker) {
        String brokerId = broker.getBrokerId();
        List<String> ids = broker.getVolumeIds();
        if (ids != null) {
            for (int i = 0; i < ids.size(); i++) {
                String volumeId = ids.get(i);
                String fallback = brokerId + "-" + (i + 1);
                ContainerStorageHelper.removeStorage(config, lifecycleManager, "amazonmq", volumeId, fallback);
            }
        }
        certManager.cleanupBrokerCerts(brokerId);
    }

    public boolean isClusterReady(Broker broker) {
        List<BrokerInstance> instances = broker.getBrokerInstances();
        if (instances == null || instances.size() < NODE_COUNT) {
            return false;
        }
        for (BrokerInstance instance : instances) {
            String url = instance.getConsoleURL();
            if (url == null) {
                return false;
            }
            HttpURLConnection conn = null;
            try {
                conn = (HttpURLConnection) URI.create(url).toURL().openConnection();
                conn.setRequestMethod("GET");
                conn.setConnectTimeout(1000);
                conn.setReadTimeout(1000);
                if (conn.getResponseCode() != 200) {
                    return false;
                }
            } catch (Exception e) {
                LOG.debugf("Cluster readiness probe for broker %s at %s: %s",
                        broker.getBrokerId(), url, e.toString());
                return false;
            } finally {
                if (conn != null) conn.disconnect();
            }
        }
        return true;
    }

    /**
     * Stops the old container for the given node, starts a new one with the target
     * version image (reusing the existing data volume), and returns the new container ID.
     * nodeIndex is 0-based; container names are 1-based.
     */
    public String upgradeNode(Broker broker, int nodeIndex, String oldContainerId, String targetVersion) {
        String brokerId = broker.getBrokerId();
        int nodeNum = nodeIndex + 1;
        String name = "floci-mq-" + brokerId + "-" + nodeNum;
        String hostname = "rabbit-" + brokerId + "-" + nodeNum;
        String networkName = "floci-mq-" + brokerId;
        String image = resolveImage(targetVersion);

        lifecycleManager.stopAndRemove(oldContainerId, null);
        lifecycleManager.removeIfExists(name);

        ContainerBuilder.Builder specBuilder = containerBuilder.newContainer(image)
                .withName(name)
                .withHostname(hostname)
                .withNetworkAliases(hostname)
                .withNetworkMode(networkName)
                .withEnv("RABBITMQ_ERLANG_COOKIE", broker.getErlangCookie())
                .withLogRotation();

        MqUser admin = broker.getUsers().isEmpty() ? null : broker.getUsers().get(0);
        if (admin != null) {
            specBuilder.withEnv("RABBITMQ_DEFAULT_USER", admin.getUsername());
            specBuilder.withEnv("RABBITMQ_DEFAULT_PASS", admin.getPassword());
        }

        boolean tlsEnabled = config.services().amazonmq().tlsEnabled();
        if (tlsEnabled) {
            String certHostDir = certManager.getCertDir(brokerId).toAbsolutePath().toString();
            specBuilder
                    .withBind(certHostDir, SSL_CONTAINER_DIR)
                    .withEnv("RABBITMQ_SSL_CERTFILE", SSL_CONTAINER_DIR + "/cert.pem")
                    .withEnv("RABBITMQ_SSL_KEYFILE", SSL_CONTAINER_DIR + "/key.pem")
                    .withEnv("RABBITMQ_SSL_CACERTFILE", SSL_CONTAINER_DIR + "/cert.pem");
        }

        if (!containerDetector.isRunningInContainer()) {
            specBuilder.withDynamicPort(AMQP_PORT).withDynamicPort(MGMT_PORT);
            if (tlsEnabled) {
                specBuilder.withDynamicPort(AMQPS_PORT);
            }
        } else {
            specBuilder.withExposedPort(AMQP_PORT).withExposedPort(MGMT_PORT);
            if (tlsEnabled) {
                specBuilder.withExposedPort(AMQPS_PORT);
            }
        }

        String volumeFallback = brokerId + "-" + nodeNum;
        if (ContainerStorageHelper.isNamedVolumeMode(config)) {
            String volumeName = ContainerStorageHelper.resourceName(config, "amazonmq", null, volumeFallback);
            lifecycleManager.ensureVolume(volumeName);
            specBuilder.withNamedVolume(volumeName, "/var/lib/rabbitmq");
        } else {
            String hostDataPath = ContainerStorageHelper.hostResourcePath(config, "amazonmq", volumeFallback)
                    .toAbsolutePath().toString();
            specBuilder.withBind(hostDataPath, "/var/lib/rabbitmq");
        }

        ContainerSpec spec = specBuilder.build();
        ContainerInfo info = lifecycleManager.createAndStart(spec);
        LOG.infov("Upgraded cluster node {0} (broker {1}) to {2}: newContainerId={3}",
                name, brokerId, targetVersion, info.containerId());
        List<String> ids = runningContainerIds.get(brokerId);
        if (ids != null && nodeIndex < ids.size()) {
            ids.set(nodeIndex, info.containerId());
        }
        return info.containerId();
    }

    String resolveImage(String engineVersion) {
        if (engineVersion == null || !engineVersion.contains(".")) {
            // No minor version -> use the configured default image.
            return config.services().amazonmq().defaultImage();
        }
        return "rabbitmq:" + engineVersion + "-management";
    }

    void waitForNode(String mgmtUrl, int timeoutSeconds) {
        long deadline = System.currentTimeMillis() + (timeoutSeconds * 1000L);
        while (System.currentTimeMillis() < deadline) {
            HttpURLConnection conn = null;
            try {
                conn = (HttpURLConnection) URI.create(mgmtUrl).toURL().openConnection();
                conn.setRequestMethod("GET");
                conn.setConnectTimeout(1000);
                conn.setReadTimeout(1000);
                if (conn.getResponseCode() == 200) {
                    return;
                }
            } catch (Exception ignored) {
                // Not ready yet.
            } finally {
                if (conn != null) conn.disconnect();
            }
            try {
                Thread.sleep(2000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
        LOG.warnv("RabbitMQ management API at {0} did not become ready within {1}s", mgmtUrl, timeoutSeconds);
    }

    boolean applyHaPolicy(String mgmtUrl, String username, String password) {
        String url = mgmtUrl + "/api/policies/%2F/ha-all";
        String body = "{\"pattern\":\".*\",\"definition\":{\"ha-mode\":\"all\","
                + "\"ha-sync-mode\":\"automatic\"},\"apply-to\":\"all\"}";
        String credentials = Base64.getEncoder()
                .encodeToString((username + ":" + password).getBytes(StandardCharsets.UTF_8));
        try (HttpClient client = HttpClient.newHttpClient()) {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(url))
                    .header("Authorization", "Basic " + credentials)
                    .header("Content-Type", "application/json")
                    .PUT(HttpRequest.BodyPublishers.ofString(body))
                    .build();
            HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
            // 201 Created or 204 No Content both indicate success.
            boolean ok = response.statusCode() == 201 || response.statusCode() == 204;
            if (!ok) {
                LOG.warnv("HA policy PUT to {0} returned {1}: {2}", url, response.statusCode(), response.body());
            }
            return ok;
        } catch (Exception e) {
            LOG.warnv("Failed to apply HA policy at {0}: {1}", url, e.getMessage());
            return false;
        }
    }

    private ExecResult exec(String containerId, String... cmd) {
        return lifecycleManager.execInContainer(containerId, cmd);
    }
}
