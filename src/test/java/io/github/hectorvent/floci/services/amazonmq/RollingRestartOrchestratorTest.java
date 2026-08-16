package io.github.hectorvent.floci.services.amazonmq;

import com.sun.net.httpserver.HttpServer;
import io.github.hectorvent.floci.config.EmulatorConfig;
import io.github.hectorvent.floci.core.common.docker.ContainerLifecycleManager;
import io.github.hectorvent.floci.core.common.docker.ContainerLifecycleManager.ExecResult;
import io.github.hectorvent.floci.services.amazonmq.container.HaProxyManager;
import io.github.hectorvent.floci.services.amazonmq.container.RabbitMqClusterManager;
import io.github.hectorvent.floci.services.amazonmq.model.Broker;
import io.github.hectorvent.floci.services.amazonmq.model.BrokerInstance;
import io.github.hectorvent.floci.services.amazonmq.model.BrokerState;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.Mockito;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class RollingRestartOrchestratorTest {

    private ContainerLifecycleManager lifecycleManager;
    private HaProxyManager haProxyManager;
    private RollingRestartOrchestrator orchestrator;
    private HttpServer httpServer;
    private String consoleUrl;

    @BeforeEach
    void setUp() throws Exception {
        lifecycleManager = Mockito.mock(ContainerLifecycleManager.class);
        RabbitMqClusterManager clusterManager = Mockito.mock(RabbitMqClusterManager.class);
        haProxyManager = Mockito.mock(HaProxyManager.class);

        EmulatorConfig config = Mockito.mock(EmulatorConfig.class);
        EmulatorConfig.ServicesConfig servicesConfig = Mockito.mock(EmulatorConfig.ServicesConfig.class);
        EmulatorConfig.AmazonMqServiceConfig amazonmqConfig = Mockito.mock(EmulatorConfig.AmazonMqServiceConfig.class);

        when(config.services()).thenReturn(servicesConfig);
        when(servicesConfig.amazonmq()).thenReturn(amazonmqConfig);
        when(amazonmqConfig.drainTimeoutSeconds()).thenReturn(0);

        when(lifecycleManager.execInContainer(anyString(), any(String[].class)))
                .thenReturn(new ExecResult(0, ""));

        httpServer = HttpServer.create(new InetSocketAddress(0), 0);
        httpServer.createContext("/", exchange -> {
            exchange.sendResponseHeaders(200, 0);
            exchange.close();
        });
        httpServer.start();

        consoleUrl = "http://localhost:" + httpServer.getAddress().getPort();

        orchestrator = new RollingRestartOrchestrator(lifecycleManager, clusterManager, haProxyManager, config);
    }

    @AfterEach
    void tearDown() {
        httpServer.stop(0);
    }

    private Broker buildBroker() {
        Broker broker = new Broker();
        broker.setBrokerId("test-broker");
        broker.setBrokerState(BrokerState.RUNNING);
        broker.setEngineVersion("3.12");
        broker.setContainerIds(new ArrayList<>(List.of("c1", "c2", "c3")));

        List<BrokerInstance> instances = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            BrokerInstance inst = new BrokerInstance();
            inst.setConsoleURL(consoleUrl);
            inst.setEndpoints(List.of());
            instances.add(inst);
        }
        broker.setBrokerInstances(instances);
        return broker;
    }

    @Test
    void performRestart_happyPath_allNodesRestarted() {
        Broker broker = buildBroker();

        orchestrator.performRestart(broker, () -> {});

        verify(haProxyManager, times(3)).drainNode(any(), anyInt());
        verify(lifecycleManager, times(3)).stopContainer(anyString(), anyInt());
        verify(lifecycleManager, times(3)).startExistingContainer(anyString());
        verify(haProxyManager, times(3)).undrainNode(any(), anyInt());
        assertEquals(BrokerState.RUNNING, broker.getBrokerState());
    }

    @Test
    void performRestart_nodeFailsToStart_setsCriticalActionRequired() {
        Broker broker = buildBroker();
        doThrow(new RuntimeException("start failed"))
                .when(lifecycleManager).startExistingContainer("c2");

        orchestrator.performRestart(broker, () -> {});

        assertEquals(BrokerState.CRITICAL_ACTION_REQUIRED, broker.getBrokerState());
    }

    @Test
    void performRestart_drainCalledBeforeStop() {
        Broker broker = buildBroker();
        InOrder order = inOrder(haProxyManager, lifecycleManager);

        orchestrator.performRestart(broker, () -> {});

        order.verify(haProxyManager).drainNode(broker, 1);
        order.verify(lifecycleManager).stopContainer("c1", 30);
        order.verify(haProxyManager).drainNode(broker, 2);
        order.verify(lifecycleManager).stopContainer("c2", 30);
        order.verify(haProxyManager).drainNode(broker, 3);
        order.verify(lifecycleManager).stopContainer("c3", 30);
    }

    @Test
    void performUpgrade_happyPath_allNodesUpgraded() {
        Broker broker = buildBroker();
        RollingRestartOrchestrator.NodeUpgradeFunction upgrader =
                (idx, oldId, version) -> "new-" + oldId;

        orchestrator.performUpgrade(broker, "3.13", upgrader, () -> {});

        assertEquals(List.of("new-c1", "new-c2", "new-c3"), broker.getContainerIds());
        assertEquals("3.13", broker.getEngineVersion());
        assertEquals(BrokerState.RUNNING, broker.getBrokerState());
    }

    @Test
    void performUpgrade_upgraderThrowsOnNode2_setsCriticalActionRequired() {
        Broker broker = buildBroker();
        RollingRestartOrchestrator.NodeUpgradeFunction upgrader = (idx, oldId, version) -> {
            if (idx == 1) throw new RuntimeException("upgrade failed on node 2");
            return "new-" + oldId;
        };

        orchestrator.performUpgrade(broker, "3.13", upgrader, () -> {});

        assertEquals(BrokerState.CRITICAL_ACTION_REQUIRED, broker.getBrokerState());
    }

    @Test
    void performUpgrade_setsEngineVersionAndClearsPending() {
        Broker broker = buildBroker();
        broker.setPendingEngineVersion("3.13");

        orchestrator.performUpgrade(broker, "3.13", (idx, oldId, v) -> "new-" + oldId, () -> {});

        assertEquals("3.13", broker.getEngineVersion());
        assertNull(broker.getPendingEngineVersion());
    }

    @Test
    void performRestart_persistCallbackCalledOnSuccess() {
        Broker broker = buildBroker();
        Runnable callback = Mockito.mock(Runnable.class);

        orchestrator.performRestart(broker, callback);

        // once for REBOOT_IN_PROGRESS, once for RUNNING
        verify(callback, times(2)).run();
    }

    @Test
    void performRestart_persistCallbackCalledOnFailure() {
        Broker broker = buildBroker();
        doThrow(new RuntimeException("start failed"))
                .when(lifecycleManager).startExistingContainer("c2");
        Runnable callback = Mockito.mock(Runnable.class);

        orchestrator.performRestart(broker, callback);

        // once for REBOOT_IN_PROGRESS, once for CRITICAL_ACTION_REQUIRED
        verify(callback, times(2)).run();
    }
}
