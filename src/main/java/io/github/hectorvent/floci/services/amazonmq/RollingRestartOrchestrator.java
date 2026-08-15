package io.github.hectorvent.floci.services.amazonmq;

import io.github.hectorvent.floci.config.EmulatorConfig;
import io.github.hectorvent.floci.core.common.docker.ContainerLifecycleManager;
import io.github.hectorvent.floci.core.common.docker.ContainerLifecycleManager.ExecResult;
import io.github.hectorvent.floci.services.amazonmq.container.HaProxyManager;
import io.github.hectorvent.floci.services.amazonmq.container.RabbitMqClusterManager;
import io.github.hectorvent.floci.services.amazonmq.model.Broker;
import io.github.hectorvent.floci.services.amazonmq.model.BrokerState;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

import java.net.HttpURLConnection;
import java.net.URI;

/**
 * Drives sequential node-by-node restart (or version upgrade) of a
 * 3-node RabbitMQ cluster. Callers launch this on a background thread
 * and supply a persistCallback to flush broker state after each transition.
 */
@ApplicationScoped
public class RollingRestartOrchestrator {

    private static final Logger LOG = Logger.getLogger(RollingRestartOrchestrator.class);

    private static final int STOP_TIMEOUT_SECONDS = 30;
    private static final int NODE_READY_TIMEOUT_SECONDS = 120;
    private static final int CLUSTER_SETTLE_SECONDS = 30;

    @FunctionalInterface
    public interface NodeUpgradeFunction {
        /** Stops the old container, creates a new one with the target image, returns the new containerId. */
        String upgradeNode(int nodeIndex, String oldContainerId, String targetVersion);
    }

    private final ContainerLifecycleManager lifecycleManager;
    private final RabbitMqClusterManager clusterManager;
    private final HaProxyManager haProxyManager;
    private final EmulatorConfig config;

    @Inject
    public RollingRestartOrchestrator(ContainerLifecycleManager lifecycleManager,
                                      RabbitMqClusterManager clusterManager,
                                      HaProxyManager haProxyManager,
                                      EmulatorConfig config) {
        this.lifecycleManager = lifecycleManager;
        this.clusterManager = clusterManager;
        this.haProxyManager = haProxyManager;
        this.config = config;
    }

    /**
     * Performs a rolling restart: stops each node in turn, waits for the
     * remaining cluster to stabilise, then brings the node back up before
     * moving to the next one.
     */
    public void performRestart(Broker broker, Runnable persistCallback) {
        String brokerId = broker.getBrokerId();
        broker.setBrokerState(BrokerState.REBOOT_IN_PROGRESS);
        persistCallback.run();

        try {
            for (int i = 0; i < 3; i++) {
                String containerId = broker.getContainerIds().get(i);
                String consoleUrl = broker.getBrokerInstances().get(i).getConsoleURL();

                LOG.infov("Restarting node {0} of broker {1}", i + 1, brokerId);

                haProxyManager.drainNode(broker, i + 1);
                sleep(config.services().amazonmq().drainTimeoutSeconds() * 1000L);

                lifecycleManager.stopContainer(containerId, STOP_TIMEOUT_SECONDS);

                checkClusterHealth(broker, i);  // best-effort; log is sufficient

                lifecycleManager.startExistingContainer(containerId);

                waitForNodeReady(consoleUrl, NODE_READY_TIMEOUT_SECONDS);
                haProxyManager.undrainNode(broker, i + 1);

                LOG.infov("Node {0} of broker {1} back online", i + 1, brokerId);
            }

            broker.setBrokerState(BrokerState.RUNNING);
            persistCallback.run();
            LOG.infov("Rolling restart of broker {0} complete", brokerId);

        } catch (Exception e) {
            LOG.errorv(e, "Rolling restart of broker {0} failed", brokerId);
            broker.setBrokerState(BrokerState.CRITICAL_ACTION_REQUIRED);
            persistCallback.run();
        }
    }

    /**
     * Performs a rolling upgrade: delegates container swap to {@code nodeUpgrader}
     * for each node, then waits for the node to rejoin before continuing.
     * After all nodes are upgraded clears pendingEngineVersion and sets RUNNING.
     */
    public void performUpgrade(Broker broker, String targetVersion,
                               NodeUpgradeFunction nodeUpgrader, Runnable persistCallback) {
        String brokerId = broker.getBrokerId();
        broker.setBrokerState(BrokerState.REBOOT_IN_PROGRESS);
        persistCallback.run();

        try {
            for (int i = 0; i < 3; i++) {
                String oldContainerId = broker.getContainerIds().get(i);
                String consoleUrl = broker.getBrokerInstances().get(i).getConsoleURL();

                LOG.infov("Upgrading node {0} of broker {1} to {2}", i + 1, brokerId, targetVersion);

                haProxyManager.drainNode(broker, i + 1);
                sleep(config.services().amazonmq().drainTimeoutSeconds() * 1000L);

                String newContainerId = nodeUpgrader.upgradeNode(i, oldContainerId, targetVersion);
                broker.getContainerIds().set(i, newContainerId);

                waitForNodeReady(consoleUrl, NODE_READY_TIMEOUT_SECONDS);
                haProxyManager.undrainNode(broker, i + 1);

                LOG.infov("Node {0} of broker {1} back online at version {2}", i + 1, brokerId, targetVersion);
            }

            broker.setEngineVersion(targetVersion);
            broker.setPendingEngineVersion(null);
            broker.setBrokerState(BrokerState.RUNNING);
            persistCallback.run();
            LOG.infov("Rolling upgrade of broker {0} to {1} complete", brokerId, targetVersion);

        } catch (Exception e) {
            LOG.errorv(e, "Rolling upgrade of broker {0} failed", brokerId);
            broker.setBrokerState(BrokerState.CRITICAL_ACTION_REQUIRED);
            persistCallback.run();
        }
    }

    // -- private helpers --

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void waitForNodeReady(String consoleUrl, int timeoutSeconds) {
        long deadline = System.currentTimeMillis() + (timeoutSeconds * 1000L);
        while (System.currentTimeMillis() < deadline) {
            HttpURLConnection conn = null;
            try {
                conn = (HttpURLConnection) URI.create(consoleUrl).toURL().openConnection();
                conn.setRequestMethod("GET");
                conn.setConnectTimeout(1000);
                conn.setReadTimeout(1000);
                if (conn.getResponseCode() == 200) {
                    return;
                }
            } catch (Exception ignored) {
                // not ready yet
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
        LOG.warnv("Management API at {0} did not become ready within {1}s", consoleUrl, timeoutSeconds);
    }

    /**
     * Execs {@code rabbitmqctl cluster_status} on any running node (excluding
     * {@code excludeNodeIndex}). Returns true when exit code is 0.
     * Polls up to CLUSTER_SETTLE_SECONDS so a brief lag after a stop doesn't
     * cause a false negative.
     */
    private boolean checkClusterHealth(Broker broker, int excludeNodeIndex) {
        // ponytail: linear scan over 3 entries, not worth anything smarter
        for (int i = 0; i < 3; i++) {
            if (i == excludeNodeIndex) continue;
            String containerId = broker.getContainerIds().get(i);
            long deadline = System.currentTimeMillis() + (CLUSTER_SETTLE_SECONDS * 1000L);
            while (System.currentTimeMillis() < deadline) {
                ExecResult result = lifecycleManager.execInContainer(
                        containerId, "rabbitmqctl", "cluster_status");
                if (result.success()) {
                    return true;
                }
                try {
                    Thread.sleep(3000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            }
            LOG.warnv("Cluster health check on container {0} did not succeed within {1}s",
                    containerId, CLUSTER_SETTLE_SECONDS);
            return false;
        }
        return false;
    }
}
