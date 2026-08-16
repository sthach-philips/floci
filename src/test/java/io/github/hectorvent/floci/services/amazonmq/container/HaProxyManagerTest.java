package io.github.hectorvent.floci.services.amazonmq.container;

import io.github.hectorvent.floci.config.EmulatorConfig;
import io.github.hectorvent.floci.core.common.docker.ContainerBuilder;
import io.github.hectorvent.floci.core.common.docker.ContainerDetector;
import io.github.hectorvent.floci.core.common.docker.ContainerLifecycleManager;
import io.github.hectorvent.floci.core.common.docker.ContainerLifecycleManager.ContainerInfo;
import io.github.hectorvent.floci.core.common.docker.ContainerLifecycleManager.EndpointInfo;
import io.github.hectorvent.floci.services.amazonmq.model.Broker;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Answers;
import org.mockito.Mockito;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class HaProxyManagerTest {

    private ContainerLifecycleManager lifecycleManager;
    private ContainerBuilder containerBuilder;
    private ContainerBuilder.Builder specBuilder;
    private HaProxyManager manager;
    private Broker broker;

    @BeforeEach
    void setUp() {
        lifecycleManager = Mockito.mock(ContainerLifecycleManager.class);
        containerBuilder = Mockito.mock(ContainerBuilder.class);
        ContainerDetector containerDetector = Mockito.mock(ContainerDetector.class);
        EmulatorConfig config = Mockito.mock(EmulatorConfig.class);

        specBuilder = Mockito.mock(ContainerBuilder.Builder.class, Answers.RETURNS_SELF);
        when(containerBuilder.newContainer(anyString())).thenReturn(specBuilder);
        when(containerDetector.isRunningInContainer()).thenReturn(false);

        manager = new HaProxyManager(containerBuilder, lifecycleManager, containerDetector, config);

        broker = new Broker();
        broker.setBrokerId("test-broker");
    }

    @Test
    void generateConfig_containsAllThreeNodeHostnames() {
        String cfg = HaProxyManager.generateConfig(broker);

        assertTrue(cfg.contains("rabbit-test-broker-1:5672"));
        assertTrue(cfg.contains("rabbit-test-broker-2:5672"));
        assertTrue(cfg.contains("rabbit-test-broker-3:5672"));
    }

    @Test
    void generateConfig_includesAmqpsBackend() {
        String cfg = HaProxyManager.generateConfig(broker);

        assertTrue(cfg.contains("amqps_nodes"));
        assertTrue(cfg.contains(":5671"));
    }

    @Test
    void startProxy_createsContainerOnBrokerNetwork() throws Exception {
        ContainerInfo info = new ContainerInfo("haproxy-id-123",
                Map.of(5672, new EndpointInfo("localhost", 45672)));
        when(lifecycleManager.createAndStart(any())).thenReturn(info);

        manager.startProxy(broker);

        verify(containerBuilder).newContainer("haproxy:lts-alpine");
        verify(specBuilder).withNetworkMode("floci-mq-test-broker");
    }

    @Test
    void stopProxy_removesContainerAndDeletesConfig() {
        broker.setHaproxyContainerId("haproxy-id");

        manager.stopProxy(broker);

        verify(lifecycleManager).stopAndRemove("haproxy-id", null);
    }

    @Test
    void drainNode_execsDrainCommandForBothBackends() {
        broker.setHaproxyContainerId("haproxy-container-id");

        manager.drainNode(broker, 2);

        verify(lifecycleManager).execInContainer(
                "haproxy-container-id", "sh", "-c",
                "echo 'set server amqp_nodes/node2 state drain' | nc 127.0.0.1 9999");
        verify(lifecycleManager).execInContainer(
                "haproxy-container-id", "sh", "-c",
                "echo 'set server amqps_nodes/node2 state drain' | nc 127.0.0.1 9999");
    }
}
