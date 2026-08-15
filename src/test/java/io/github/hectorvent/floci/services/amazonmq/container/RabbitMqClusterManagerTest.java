package io.github.hectorvent.floci.services.amazonmq.container;

import io.github.hectorvent.floci.config.EmulatorConfig;
import io.github.hectorvent.floci.core.common.RegionResolver;
import io.github.hectorvent.floci.core.common.docker.ContainerBuilder;
import io.github.hectorvent.floci.core.common.docker.ContainerDetector;
import io.github.hectorvent.floci.core.common.docker.ContainerLifecycleManager;
import io.github.hectorvent.floci.core.common.docker.ContainerLifecycleManager.ContainerInfo;
import io.github.hectorvent.floci.core.common.docker.ContainerLogStreamer;
import io.github.hectorvent.floci.services.amazonmq.model.Broker;
import io.github.hectorvent.floci.services.amazonmq.model.MqUser;
import io.github.hectorvent.floci.services.amazonmq.tls.AmazonMqCertificateManager;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Answers;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class RabbitMqClusterManagerTest {

    private ContainerLifecycleManager lifecycleManager;
    private ContainerBuilder containerBuilder;
    private RabbitMqClusterManager manager;

    @BeforeEach
    void setUp() {
        lifecycleManager = Mockito.mock(ContainerLifecycleManager.class);
        containerBuilder = Mockito.mock(ContainerBuilder.class);
        ContainerDetector containerDetector = Mockito.mock(ContainerDetector.class);
        EmulatorConfig config = Mockito.mock(EmulatorConfig.class);
        EmulatorConfig.ServicesConfig servicesConfig = Mockito.mock(EmulatorConfig.ServicesConfig.class);
        EmulatorConfig.AmazonMqServiceConfig amazonmqConfig = Mockito.mock(EmulatorConfig.AmazonMqServiceConfig.class);
        EmulatorConfig.StorageConfig storageConfig = Mockito.mock(EmulatorConfig.StorageConfig.class);

        when(config.services()).thenReturn(servicesConfig);
        when(servicesConfig.amazonmq()).thenReturn(amazonmqConfig);
        when(amazonmqConfig.tlsEnabled()).thenReturn(false);
        when(amazonmqConfig.defaultImage()).thenReturn("rabbitmq:management");
        when(config.storage()).thenReturn(storageConfig);
        // Non-absolute -> isNamedVolumeMode returns true, uses Docker volumes not host paths.
        when(storageConfig.hostPersistentPath()).thenReturn("data");
        when(config.docker()).thenReturn(null);
        when(lifecycleManager.createNetwork(anyString())).thenReturn("net-id");
        when(containerDetector.isRunningInContainer()).thenReturn(false);

        // RETURNS_SELF covers all the withX(...) builder chain; build() returns null which is fine.
        ContainerBuilder.Builder specBuilder = Mockito.mock(ContainerBuilder.Builder.class, Answers.RETURNS_SELF);
        when(containerBuilder.newContainer(anyString())).thenReturn(specBuilder);

        manager = new RabbitMqClusterManager(
                containerBuilder,
                lifecycleManager,
                Mockito.mock(ContainerLogStreamer.class),
                containerDetector,
                config,
                Mockito.mock(RegionResolver.class),
                Mockito.mock(AmazonMqCertificateManager.class));
    }

    @Test
    void upgradeNode_stopsOldContainerStartsNewOne_returnsNewContainerId() {
        ContainerInfo newInfo = new ContainerInfo("new-container-id", Map.of());
        when(lifecycleManager.createAndStart(any())).thenReturn(newInfo);

        Broker broker = new Broker();
        broker.setBrokerId("broker-id");
        broker.setErlangCookie("TESTCOOKIE");
        MqUser admin = new MqUser();
        admin.setUsername("admin");
        admin.setPassword("pass123456789");
        broker.setUsers(List.of(admin));

        String result = manager.upgradeNode(broker, 0, "old-container-id", "3.13");

        assertEquals("new-container-id", result);
        verify(lifecycleManager).stopAndRemove("old-container-id", null);
        verify(lifecycleManager).removeIfExists("floci-mq-broker-id-1");
        verify(containerBuilder).newContainer("rabbitmq:3.13-management");
        verify(lifecycleManager).createAndStart(any());
    }

    @Test
    @SuppressWarnings("unchecked")
    void upgradeNode_updatesRunningContainerIds_stopAllStopsNewContainer() throws Exception {
        ContainerInfo newInfo = new ContainerInfo("new-container-id", Map.of());
        when(lifecycleManager.createAndStart(any())).thenReturn(newInfo);

        Broker broker = new Broker();
        broker.setBrokerId("broker-id");
        broker.setErlangCookie("TESTCOOKIE");
        MqUser admin = new MqUser();
        admin.setUsername("admin");
        admin.setPassword("pass123456789");
        broker.setUsers(List.of(admin));

        // Pre-populate the private map so stopAll can iterate it.
        Field f = RabbitMqClusterManager.class.getDeclaredField("runningContainerIds");
        f.setAccessible(true);
        Map<String, List<String>> map = (Map<String, List<String>>) f.get(manager);
        map.put("broker-id", new ArrayList<>(List.of("old-container-id", "c2", "c3")));

        manager.upgradeNode(broker, 0, "old-container-id", "3.13");
        manager.stopAll();

        verify(lifecycleManager).stopAndRemove("new-container-id", null);
    }

    @Test
    void startCluster_node3Fails_cleansUpPreviouslyStartedContainers() {
        ContainerInfo info1 = new ContainerInfo("container-1", Map.of());
        ContainerInfo info2 = new ContainerInfo("container-2", Map.of());

        when(lifecycleManager.createAndStart(any()))
                .thenReturn(info1)
                .thenReturn(info2)
                .thenThrow(new RuntimeException("node 3 failed to start"));

        Broker broker = new Broker();
        broker.setBrokerId("test-broker");
        broker.setUsers(List.of());

        assertThrows(RuntimeException.class, () -> manager.startCluster(broker));

        verify(lifecycleManager).stopAndRemove("container-1", null);
        verify(lifecycleManager).stopAndRemove("container-2", null);
        verify(lifecycleManager).removeNetwork("floci-mq-test-broker");
        // container-3 never reached containerIds.add() so it must not be in the cleanup list
        verify(lifecycleManager, never()).stopAndRemove(Mockito.eq("container-3"), any());
    }
}
