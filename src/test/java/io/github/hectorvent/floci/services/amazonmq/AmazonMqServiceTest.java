package io.github.hectorvent.floci.services.amazonmq;

import io.github.hectorvent.floci.config.EmulatorConfig;
import io.github.hectorvent.floci.core.common.AwsException;
import io.github.hectorvent.floci.core.common.RegionResolver;
import io.github.hectorvent.floci.core.common.docker.ContainerLifecycleManager;
import io.github.hectorvent.floci.core.storage.InMemoryStorage;
import io.github.hectorvent.floci.core.storage.AccountAwareStorageBackend;
import io.github.hectorvent.floci.core.storage.StorageFactory;
import io.github.hectorvent.floci.services.amazonmq.container.HaProxyManager;
import io.github.hectorvent.floci.services.amazonmq.container.RabbitMqClusterManager;
import io.github.hectorvent.floci.services.amazonmq.container.RabbitMqManager;
import io.github.hectorvent.floci.services.amazonmq.container.ToxiproxyManager;
import io.github.hectorvent.floci.services.amazonmq.RollingRestartOrchestrator;
import io.github.hectorvent.floci.services.amazonmq.model.Broker;
import io.github.hectorvent.floci.services.amazonmq.model.BrokerInstance;
import io.github.hectorvent.floci.services.amazonmq.model.BrokerState;
import io.github.hectorvent.floci.services.amazonmq.model.MqUser;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class AmazonMqServiceTest {

    private AmazonMqService service;

    // Set by realModeServiceWithClusterManager(); used to reconfigure mocks per-test.
    private RabbitMqClusterManager clusterManagerMock;
    private ToxiproxyManager toxiproxyManagerMock;

    @BeforeEach
    void setUp() {
        StorageFactory storageFactory = Mockito.mock(StorageFactory.class);
        when(storageFactory.create(Mockito.anyString(), Mockito.anyString(), Mockito.any()))
                .thenReturn(AccountAwareStorageBackend.inMemory("000000000000"));

        EmulatorConfig config = Mockito.mock(EmulatorConfig.class);
        var servicesConfig = Mockito.mock(EmulatorConfig.ServicesConfig.class);
        var mqConfig = Mockito.mock(EmulatorConfig.AmazonMqServiceConfig.class);
        when(config.services()).thenReturn(servicesConfig);
        when(servicesConfig.amazonmq()).thenReturn(mqConfig);
        when(mqConfig.mock()).thenReturn(true);
        when(config.defaultRegion()).thenReturn("us-east-1");

        RegionResolver regionResolver = new RegionResolver("us-east-1", "000000000000");
        RabbitMqManager rabbitMqManager = Mockito.mock(RabbitMqManager.class);
        service = new AmazonMqService(storageFactory, config, regionResolver, rabbitMqManager);
    }

    private CreateBrokerParams rabbitParams(String name) {
        return new CreateBrokerParams(name, "RABBITMQ", null, "SINGLE_INSTANCE",
                "mq.t3.micro", false, false,
                List.of(new MqUser("admin", "AdminPass123", true, null)), null, null);
    }

    @Test
    void createBrokerComesUpRunningWithEndpoints() {
        Broker broker = service.createBroker(rabbitParams("orders"));

        assertEquals("orders", broker.getBrokerName());
        assertEquals("RABBITMQ", broker.getEngineType());
        assertEquals(BrokerState.RUNNING, broker.getBrokerState());
        assertTrue(broker.getBrokerId().startsWith("b-"));
        assertTrue(broker.getBrokerArn().contains(":mq:"));
        assertTrue(broker.getBrokerArn().contains("orders"));
        assertFalse(broker.getBrokerInstances().isEmpty());
        assertFalse(broker.getBrokerInstances().get(0).getEndpoints().isEmpty());
    }

    @Test
    void createBrokerDefaultsEngineVersionWhenAbsent() {
        Broker broker = service.createBroker(rabbitParams("orders"));
        assertEquals("3.13", broker.getEngineVersion());
    }

    @Test
    void createBrokerRejectsNonRabbitEngine() {
        CreateBrokerParams activeMq = new CreateBrokerParams("legacy", "ACTIVEMQ", null,
                "SINGLE_INSTANCE", "mq.t3.micro", false, false, null, null, null);
        assertThrows(AwsException.class, () -> service.createBroker(activeMq));
    }

    @Test
    void createBrokerRejectsNonSingleInstanceDeployment() {
        CreateBrokerParams cluster = new CreateBrokerParams("ha", "RABBITMQ", null,
                "CLUSTER_MULTI_AZ", "mq.t3.micro", false, false, null, null, null);
        assertThrows(AwsException.class, () -> service.createBroker(cluster));
    }

    @Test
    void createBrokerRejectsDuplicateName() {
        service.createBroker(rabbitParams("orders"));
        assertThrows(AwsException.class, () -> service.createBroker(rabbitParams("orders")));
    }

    @Test
    void describeBrokerThrowsWhenMissing() {
        assertThrows(AwsException.class, () -> service.describeBroker("b-does-not-exist"));
    }

    @Test
    void deleteBrokerRemovesIt() {
        Broker broker = service.createBroker(rabbitParams("orders"));
        service.deleteBroker(broker.getBrokerId());
        assertTrue(service.listBrokers().isEmpty());
    }

    @Test
    void userApiRejectedForRabbitMq() {
        // The standalone User API applies only to ActiveMQ; AWS rejects it for
        // RabbitMQ brokers, and every broker we host is RabbitMQ.
        Broker broker = service.createBroker(rabbitParams("orders"));
        String id = broker.getBrokerId();

        assertThrows(AwsException.class,
                () -> service.createUser(id, new MqUser("alice", "AnotherPass99", false, null)));
        assertThrows(AwsException.class, () -> service.listUsers(id));
        assertThrows(AwsException.class, () -> service.describeUser(id, "alice"));
        assertThrows(AwsException.class, () -> service.deleteUser(id, "alice"));
    }

    @Test
    void createBrokerSeedsAdminUser() {
        Broker broker = service.createBroker(rabbitParams("orders"));
        assertEquals(1, broker.getUsers().size());
        assertEquals("admin", broker.getUsers().get(0).getUsername());
        assertEquals("AdminPass123", broker.getUsers().get(0).getPassword());
    }

    @Test
    void createBrokerRequiresExactlyOneUser() {
        CreateBrokerParams noUsers = new CreateBrokerParams("orders", "RABBITMQ", null,
                "SINGLE_INSTANCE", "mq.t3.micro", false, false, null, null, null);
        assertThrows(AwsException.class, () -> service.createBroker(noUsers));
    }

    @Test
    void createBrokerRejectsWeakPassword() {
        CreateBrokerParams weak = new CreateBrokerParams("orders", "RABBITMQ", null,
                "SINGLE_INSTANCE", "mq.t3.micro", false, false,
                List.of(new MqUser("admin", "short", true, null)), null, null);
        assertThrows(AwsException.class, () -> service.createBroker(weak));
    }

    @Test
    void createBrokerMarksFailedWhenProvisioningThrows() {
        AmazonMqService realModeService = realModeServiceWithFailingManager();

        assertThrows(AwsException.class,
                () -> realModeService.createBroker(rabbitParams("orders")));

        // The failed broker is persisted as CREATION_FAILED, not left dangling.
        List<Broker> brokers = realModeService.listBrokers();
        assertEquals(1, brokers.size());
        assertEquals(BrokerState.CREATION_FAILED, brokers.get(0).getBrokerState());
    }

    @Test
    void rebootRunningBrokerStaysRunning() {
        Broker broker = service.createBroker(rabbitParams("orders"));
        Broker rebooted = service.rebootBroker(broker.getBrokerId());
        assertEquals(BrokerState.RUNNING, rebooted.getBrokerState());
    }

    @Test
    void rebootRejectsNonRunningBroker() {
        // A failed-provisioning broker is CREATION_FAILED; AWS allows RebootBroker
        // only on a RUNNING broker, so rebooting it must throw rather than promote
        // it (with no backing container) to RUNNING.
        AmazonMqService realModeService = realModeServiceWithFailingManager();
        assertThrows(AwsException.class,
                () -> realModeService.createBroker(rabbitParams("orders")));
        Broker failed = realModeService.listBrokers().get(0);
        assertEquals(BrokerState.CREATION_FAILED, failed.getBrokerState());

        assertThrows(AwsException.class, () -> realModeService.rebootBroker(failed.getBrokerId()));
    }

    private CreateBrokerParams clusterParams(String name) {
        return new CreateBrokerParams(name, "RABBITMQ", null, "CLUSTER_MULTI_AZ",
                "mq.m5.large", false, false,
                List.of(new MqUser("admin", "AdminPass123", true, null)), null, null);
    }

    @Test
    void createClusterBrokerInMockMode() {
        Broker broker = service.createBroker(clusterParams("ha-orders"));

        assertEquals("ha-orders", broker.getBrokerName());
        assertEquals("RABBITMQ", broker.getEngineType());
        assertEquals("CLUSTER_MULTI_AZ", broker.getDeploymentMode());
        assertEquals(BrokerState.RUNNING, broker.getBrokerState());
        assertFalse(broker.getBrokerInstances().isEmpty());
    }

    @Test
    void createClusterBrokerRejectsInvalidEngine() {
        CreateBrokerParams params = new CreateBrokerParams("ha-active", "ACTIVEMQ", null,
                "CLUSTER_MULTI_AZ", "mq.m5.large", false, false,
                List.of(new MqUser("admin", "AdminPass123", true, null)), null, null);
        assertThrows(AwsException.class, () -> service.createBroker(params));
    }

    @Test
    void rebootClusterBrokerRequiresRunning() {
        // Put a CLUSTER_MULTI_AZ broker into a non-RUNNING state by creating it via
        // a real-mode service with a failing manager, then attempt reboot.
        AmazonMqService realMode = realModeServiceWithFailingClusterManager();
        assertThrows(AwsException.class,
                () -> realMode.createBroker(clusterParams("ha-fail")));
        Broker failed = realMode.listBrokers().get(0);
        assertEquals(BrokerState.CREATION_FAILED, failed.getBrokerState());

        assertThrows(AwsException.class, () -> realMode.rebootBroker(failed.getBrokerId()));
    }

    @Test
    void updateBrokerSetsEngineVersion() {
        Broker broker = service.createBroker(clusterParams("ha-update"));
        Broker updated = service.updateBroker(broker.getBrokerId(), "3.12");
        assertEquals("3.12", updated.getPendingEngineVersion());
    }

    @Test
    void updateBrokerRequiresRunning() {
        AmazonMqService realMode = realModeServiceWithFailingClusterManager();
        assertThrows(AwsException.class,
                () -> realMode.createBroker(clusterParams("ha-fail2")));
        Broker failed = realMode.listBrokers().get(0);

        assertThrows(AwsException.class,
                () -> realMode.updateBroker(failed.getBrokerId(), "3.12"));
    }

    @Test
    void deleteClusterBrokerRemovesFromStorage() {
        Broker broker = service.createBroker(clusterParams("ha-delete"));
        service.deleteBroker(broker.getBrokerId());
        assertThrows(AwsException.class, () -> service.describeBroker(broker.getBrokerId()));
    }

    private AmazonMqService realModeServiceWithFailingClusterManager() {
        StorageFactory storageFactory = Mockito.mock(StorageFactory.class);
        when(storageFactory.create(Mockito.anyString(), Mockito.anyString(), Mockito.any()))
                .thenReturn(AccountAwareStorageBackend.inMemory("000000000000"));

        EmulatorConfig config = Mockito.mock(EmulatorConfig.class);
        var servicesConfig = Mockito.mock(EmulatorConfig.ServicesConfig.class);
        var mqConfig = Mockito.mock(EmulatorConfig.AmazonMqServiceConfig.class);
        when(config.services()).thenReturn(servicesConfig);
        when(servicesConfig.amazonmq()).thenReturn(mqConfig);
        when(mqConfig.mock()).thenReturn(false);
        when(config.defaultRegion()).thenReturn("us-east-1");

        RegionResolver regionResolver = new RegionResolver("us-east-1", "000000000000");
        RabbitMqManager rabbitMqManager = Mockito.mock(RabbitMqManager.class);
        RabbitMqClusterManager clusterManager = Mockito.mock(RabbitMqClusterManager.class);
        HaProxyManager haProxyManager = Mockito.mock(HaProxyManager.class);
        ToxiproxyManager toxiproxyManager = Mockito.mock(ToxiproxyManager.class);
        RollingRestartOrchestrator restartOrchestrator = Mockito.mock(RollingRestartOrchestrator.class);
        Mockito.doThrow(new RuntimeException("docker unavailable"))
                .when(clusterManager).startCluster(Mockito.any());
        return new AmazonMqService(storageFactory, config, regionResolver, rabbitMqManager,
                clusterManager, haProxyManager, toxiproxyManager, restartOrchestrator);
    }

    private AmazonMqService realModeServiceWithFailingManager() {
        StorageFactory storageFactory = Mockito.mock(StorageFactory.class);
        when(storageFactory.create(Mockito.anyString(), Mockito.anyString(), Mockito.any()))
                .thenReturn(AccountAwareStorageBackend.inMemory("000000000000"));

        EmulatorConfig config = Mockito.mock(EmulatorConfig.class);
        var servicesConfig = Mockito.mock(EmulatorConfig.ServicesConfig.class);
        var mqConfig = Mockito.mock(EmulatorConfig.AmazonMqServiceConfig.class);
        when(config.services()).thenReturn(servicesConfig);
        when(servicesConfig.amazonmq()).thenReturn(mqConfig);
        when(mqConfig.mock()).thenReturn(false);
        when(config.defaultRegion()).thenReturn("us-east-1");

        RegionResolver regionResolver = new RegionResolver("us-east-1", "000000000000");
        RabbitMqManager failingManager = Mockito.mock(RabbitMqManager.class);
        Mockito.doThrow(new RuntimeException("docker unavailable"))
                .when(failingManager).startContainer(Mockito.any());
        return new AmazonMqService(storageFactory, config, regionResolver, failingManager);
    }

    @Test
    void deleteBrokerRejectsDuringReboot() {
        Broker broker = service.createBroker(rabbitParams("rebooting"));
        broker.setBrokerState(BrokerState.REBOOT_IN_PROGRESS);
        AwsException ex = assertThrows(AwsException.class,
                () -> service.deleteBroker(broker.getBrokerId()));
        assertEquals(400, ex.getHttpStatus());
        assertTrue(ex.getMessage().contains("reboot"));
    }

    // ---------------------------------------------------------------------------
    // adoptClusterBrokers / addAmqpsEndpoints
    // ---------------------------------------------------------------------------

    private AmazonMqService realModeServiceWithClusterManager() throws java.io.IOException {
        return realModeServiceWithClusterManager(false);
    }

    private AmazonMqService realModeServiceWithClusterManager(boolean tlsEnabled) throws java.io.IOException {
        StorageFactory storageFactory = Mockito.mock(StorageFactory.class);
        when(storageFactory.create(Mockito.anyString(), Mockito.anyString(), Mockito.any()))
                .thenReturn(AccountAwareStorageBackend.inMemory("000000000000"));

        EmulatorConfig config = Mockito.mock(EmulatorConfig.class);
        var servicesConfig = Mockito.mock(EmulatorConfig.ServicesConfig.class);
        var mqConfig = Mockito.mock(EmulatorConfig.AmazonMqServiceConfig.class);
        when(config.services()).thenReturn(servicesConfig);
        when(servicesConfig.amazonmq()).thenReturn(mqConfig);
        when(mqConfig.mock()).thenReturn(false);
        when(mqConfig.tlsEnabled()).thenReturn(tlsEnabled);
        when(config.defaultRegion()).thenReturn("us-east-1");

        RegionResolver regionResolver = new RegionResolver("us-east-1", "000000000000");
        RabbitMqManager rabbitMqManager = Mockito.mock(RabbitMqManager.class);
        clusterManagerMock = Mockito.mock(RabbitMqClusterManager.class);
        HaProxyManager haProxyManager = Mockito.mock(HaProxyManager.class);
        toxiproxyManagerMock = Mockito.mock(ToxiproxyManager.class);
        RollingRestartOrchestrator restartOrchestrator = Mockito.mock(RollingRestartOrchestrator.class);

        var endpoint = new ContainerLifecycleManager.EndpointInfo("localhost", 5672);
        Mockito.doReturn(endpoint).when(haProxyManager).startProxy(Mockito.any());
        when(toxiproxyManagerMock.startProxy(Mockito.any())).thenReturn(endpoint);
        when(clusterManagerMock.adoptCluster(Mockito.any())).thenReturn(true);
        when(toxiproxyManagerMock.getAmqpsEndpoint(Mockito.any()))
                .thenReturn(new ContainerLifecycleManager.EndpointInfo("localhost", 5671));

        return new AmazonMqService(storageFactory, config, regionResolver, rabbitMqManager,
                clusterManagerMock, haProxyManager, toxiproxyManagerMock, restartOrchestrator);
    }

    @Test
    void adoptClusterBrokers_successfulAdoption_brokerStaysRunning() throws Exception {
        AmazonMqService svc = realModeServiceWithClusterManager();
        Broker broker = svc.createBroker(clusterParams("adopt-ok"));
        assertEquals(BrokerState.RUNNING, broker.getBrokerState());

        svc.init();

        assertEquals(BrokerState.RUNNING, svc.describeBroker(broker.getBrokerId()).getBrokerState());
    }

    @Test
    void adoptClusterBrokers_adoptFails_marksCriticalActionRequired() throws Exception {
        AmazonMqService svc = realModeServiceWithClusterManager();
        Broker broker = svc.createBroker(clusterParams("adopt-fail"));

        // Reconfigure the mock so adoption fails when init() runs.
        when(clusterManagerMock.adoptCluster(Mockito.any())).thenReturn(false);
        svc.init();

        assertEquals(BrokerState.CRITICAL_ACTION_REQUIRED,
                svc.describeBroker(broker.getBrokerId()).getBrokerState());
    }

    @Test
    void adoptClusterBrokers_skipsNonClusterBrokers() throws Exception {
        AmazonMqService svc = realModeServiceWithClusterManager();
        // Single-instance broker -- adoption loop must skip it entirely.
        svc.createBroker(rabbitParams("single-skip"));

        svc.init();

        verify(clusterManagerMock, never()).adoptCluster(Mockito.any());
    }

    @Test
    void adoptClusterBrokers_skipsDeletionInProgress() throws Exception {
        AmazonMqService svc = realModeServiceWithClusterManager();
        Broker broker = svc.createBroker(clusterParams("del-in-progress"));
        // Simulate the broker being mid-delete before the emulator restarted.
        broker.setBrokerState(BrokerState.DELETION_IN_PROGRESS);

        svc.init();

        verify(clusterManagerMock, never()).adoptCluster(Mockito.any());
    }

    @Test
    void createClusterBrokerWithTls_addsAmqpsEndpoints() throws Exception {
        AmazonMqService svc = realModeServiceWithClusterManager(true);
        // Populate broker instances during startCluster so addAmqpsEndpoints has instances to update.
        Mockito.doAnswer(inv -> {
            Broker b = inv.getArgument(0);
            b.setBrokerInstances(List.of(new BrokerInstance("", List.of("amqp://localhost:5672"), "localhost")));
            return null;
        }).when(clusterManagerMock).startCluster(Mockito.any());

        Broker broker = svc.createBroker(clusterParams("tls-broker"));

        boolean hasAmqps = broker.getBrokerInstances().stream()
                .flatMap(i -> i.getEndpoints().stream())
                .anyMatch(e -> e.startsWith("amqps://"));
        assertTrue(hasAmqps);
    }

    @Test
    void addAmqpsEndpoints_resilientToToxiproxyFailure() throws Exception {
        AmazonMqService svc = realModeServiceWithClusterManager(true);
        Mockito.doThrow(new RuntimeException("toxiproxy unavailable"))
                .when(toxiproxyManagerMock).getAmqpsEndpoint(Mockito.any());

        // addAmqpsEndpoints swallows the exception; createBroker must not throw.
        assertDoesNotThrow(() -> svc.createBroker(clusterParams("resilient")));
    }
}
