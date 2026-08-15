package io.github.hectorvent.floci.services.amazonmq.container;

import io.github.hectorvent.floci.config.EmulatorConfig;
import io.github.hectorvent.floci.core.common.docker.ContainerBuilder;
import io.github.hectorvent.floci.core.common.docker.ContainerDetector;
import io.github.hectorvent.floci.core.common.docker.ContainerLifecycleManager;
import io.github.hectorvent.floci.core.common.docker.ContainerLifecycleManager.ContainerInfo;
import io.github.hectorvent.floci.core.common.docker.ContainerLifecycleManager.EndpointInfo;
import io.github.hectorvent.floci.core.common.docker.ContainerSpec;
import io.github.hectorvent.floci.services.amazonmq.model.Broker;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Provisions an HAProxy container as the stable AMQP endpoint for a
 * 3-node RabbitMQ cluster.  The container joins the cluster's dedicated
 * Docker network and round-robins across the three nodes.
 *
 * <p>Not yet wired into the cluster provisioning flow -- see RabbitMqClusterManager.
 */
@ApplicationScoped
public class HaProxyManager {

    private static final Logger LOG = Logger.getLogger(HaProxyManager.class);
    private static final String HAPROXY_IMAGE = "haproxy:lts-alpine";
    private static final int AMQP_PORT = 5672;
    private static final int AMQPS_PORT = 5671;
    private static final int MGMT_PORT = 15672;

    private final ContainerBuilder containerBuilder;
    private final ContainerLifecycleManager lifecycleManager;
    private final ContainerDetector containerDetector;
    private final EmulatorConfig config;

    @Inject
    public HaProxyManager(ContainerBuilder containerBuilder,
                          ContainerLifecycleManager lifecycleManager,
                          ContainerDetector containerDetector,
                          EmulatorConfig config) {
        this.containerBuilder = containerBuilder;
        this.lifecycleManager = lifecycleManager;
        this.containerDetector = containerDetector;
        this.config = config;
    }

    /**
     * Generates the HAProxy config, writes it to a temp file, starts the
     * HAProxy container, and returns an {@link EndpointInfo} for the AMQP
     * frontend that clients should connect to.
     */
    public EndpointInfo startProxy(Broker broker) throws IOException {
        String brokerId = broker.getBrokerId();
        String containerName = "floci-mq-" + brokerId + "-haproxy";
        String networkName = "floci-mq-" + brokerId;

        // Write config to a predictable temp path so stopProxy can delete it.
        Path cfgPath = configPath(brokerId);
        Files.createDirectories(cfgPath.getParent());
        Files.writeString(cfgPath, generateConfig(broker));
        LOG.infov("HAProxy config written to {0}", cfgPath);

        lifecycleManager.removeIfExists(containerName);

        ContainerBuilder.Builder specBuilder = containerBuilder.newContainer(HAPROXY_IMAGE)
                .withName(containerName)
                .withHostname("haproxy-" + brokerId)
                .withNetworkAliases("haproxy-" + brokerId)
                .withNetworkMode(networkName)
                .withReadOnlyBind(cfgPath.toAbsolutePath().toString(),
                        "/usr/local/etc/haproxy/haproxy.cfg")
                .withLogRotation();

        if (!containerDetector.isRunningInContainer()) {
            specBuilder.withDynamicPort(AMQP_PORT).withDynamicPort(AMQPS_PORT).withDynamicPort(MGMT_PORT);
        } else {
            specBuilder.withExposedPort(AMQP_PORT).withExposedPort(AMQPS_PORT).withExposedPort(MGMT_PORT);
        }

        ContainerSpec spec = specBuilder.build();
        ContainerInfo info;
        try {
            info = lifecycleManager.createAndStart(spec);
        } catch (RuntimeException e) {
            lifecycleManager.removeIfExists(containerName);
            throw e;
        }

        broker.setHaproxyContainerId(info.containerId());
        LOG.infov("HAProxy container {0} started for broker {1}", info.containerId(), brokerId);

        return info.getEndpoint(AMQP_PORT);
    }

    /**
     * Stops and removes the HAProxy container, then deletes the generated config file.
     */
    public void stopProxy(Broker broker) {
        String containerId = broker.getHaproxyContainerId();
        if (containerId != null) {
            lifecycleManager.stopAndRemove(containerId, null);
            LOG.infov("HAProxy container {0} stopped and removed", containerId);
        } else {
            // Fall back to name-based removal if ID was not persisted (e.g. after restart).
            lifecycleManager.removeIfExists("floci-mq-" + broker.getBrokerId() + "-haproxy");
        }

        Path cfgPath = configPath(broker.getBrokerId());
        try {
            Files.deleteIfExists(cfgPath);
        } catch (IOException e) {
            LOG.warnv("Could not delete HAProxy config {0}: {1}", cfgPath, e.getMessage());
        }
    }

    private static Path configPath(String brokerId) {
        return Path.of(System.getProperty("java.io.tmpdir"),
                "floci-haproxy-" + brokerId + ".cfg");
    }

    public EndpointInfo getAmqpsEndpoint(Broker broker) {
        return lifecycleManager.resolveEndpoint(broker.getHaproxyContainerId(), AMQPS_PORT);
    }

    public void drainNode(Broker broker, int nodeIndex) {
        String containerId = broker.getHaproxyContainerId();
        String amqpCmd = "echo 'set server amqp_nodes/node" + nodeIndex + " state drain' | nc 127.0.0.1 9999";
        String amqpsCmd = "echo 'set server amqps_nodes/node" + nodeIndex + " state drain' | nc 127.0.0.1 9999";
        lifecycleManager.execInContainer(containerId, "sh", "-c", amqpCmd);
        lifecycleManager.execInContainer(containerId, "sh", "-c", amqpsCmd);
    }

    public void undrainNode(Broker broker, int nodeIndex) {
        String containerId = broker.getHaproxyContainerId();
        String amqpCmd = "echo 'set server amqp_nodes/node" + nodeIndex + " state ready' | nc 127.0.0.1 9999";
        String amqpsCmd = "echo 'set server amqps_nodes/node" + nodeIndex + " state ready' | nc 127.0.0.1 9999";
        lifecycleManager.execInContainer(containerId, "sh", "-c", amqpCmd);
        lifecycleManager.execInContainer(containerId, "sh", "-c", amqpsCmd);
    }

    static String generateConfig(Broker broker) {
        String id = broker.getBrokerId();
        return "global\n"
                + "    log stdout format raw local0\n"
                + "    maxconn 4096\n"
                + "    stats socket ipv4@127.0.0.1:9999 level admin\n"
                + "\n"
                + "defaults\n"
                + "    mode tcp\n"
                + "    timeout connect 5s\n"
                + "    timeout client 30s\n"
                + "    timeout server 30s\n"
                + "    timeout check 5s\n"
                + "\n"
                + "frontend amqp_frontend\n"
                + "    bind *:5672\n"
                + "    default_backend amqp_nodes\n"
                + "\n"
                + "backend amqp_nodes\n"
                + "    balance roundrobin\n"
                + "    option tcp-check\n"
                + "    server node1 rabbit-" + id + "-1:5672 check inter 2s fall 3 rise 2\n"
                + "    server node2 rabbit-" + id + "-2:5672 check inter 2s fall 3 rise 2\n"
                + "    server node3 rabbit-" + id + "-3:5672 check inter 2s fall 3 rise 2\n"
                + "\n"
                + "frontend amqps_frontend\n"
                + "    bind *:5671\n"
                + "    default_backend amqps_nodes\n"
                + "\n"
                + "backend amqps_nodes\n"
                + "    balance roundrobin\n"
                + "    option tcp-check\n"
                + "    server node1 rabbit-" + id + "-1:5671 check inter 2s fall 3 rise 2\n"
                + "    server node2 rabbit-" + id + "-2:5671 check inter 2s fall 3 rise 2\n"
                + "    server node3 rabbit-" + id + "-3:5671 check inter 2s fall 3 rise 2\n"
                + "\n"
                + "frontend mgmt_frontend\n"
                + "    bind *:15672\n"
                + "    mode http\n"
                + "    default_backend mgmt_nodes\n"
                + "\n"
                + "backend mgmt_nodes\n"
                + "    mode http\n"
                + "    balance roundrobin\n"
                + "    option httpchk GET /\n"
                + "    server node1 rabbit-" + id + "-1:15672 check inter 5s\n"
                + "    server node2 rabbit-" + id + "-2:15672 check inter 5s\n"
                + "    server node3 rabbit-" + id + "-3:15672 check inter 5s\n";
    }
}
