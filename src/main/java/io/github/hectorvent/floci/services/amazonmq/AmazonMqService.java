package io.github.hectorvent.floci.services.amazonmq;

import com.fasterxml.jackson.core.type.TypeReference;
import io.github.hectorvent.floci.config.EmulatorConfig;
import io.github.hectorvent.floci.core.common.AwsArnUtils;
import io.github.hectorvent.floci.core.common.AwsException;
import io.github.hectorvent.floci.core.common.RegionResolver;
import io.github.hectorvent.floci.core.storage.AccountAwareStorageBackend;
import io.github.hectorvent.floci.core.storage.StorageBackend;
import io.github.hectorvent.floci.core.storage.StorageFactory;
import io.github.hectorvent.floci.services.amazonmq.container.HaProxyManager;
import io.github.hectorvent.floci.services.amazonmq.container.RabbitMqClusterManager;
import io.github.hectorvent.floci.services.amazonmq.container.RabbitMqManager;
import io.github.hectorvent.floci.services.amazonmq.container.ToxiproxyManager;
import io.github.hectorvent.floci.services.amazonmq.model.Broker;
import io.github.hectorvent.floci.services.amazonmq.model.BrokerInstance;
import io.github.hectorvent.floci.services.amazonmq.model.BrokerState;
import io.github.hectorvent.floci.services.amazonmq.model.MqUser;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

@ApplicationScoped
public class AmazonMqService {

    private static final Logger LOG = Logger.getLogger(AmazonMqService.class);
    private static final String ENGINE_RABBITMQ = "RABBITMQ";
    private static final String DEFAULT_ENGINE_VERSION = "3.13";
    private static final String DEPLOYMENT_SINGLE_INSTANCE = "SINGLE_INSTANCE";
    private static final String DEPLOYMENT_CLUSTER = "CLUSTER_MULTI_AZ";

    private final StorageBackend<String, Broker> storage;
    private final EmulatorConfig config;
    private final RegionResolver regionResolver;
    private final RabbitMqManager rabbitMqManager;
    private final RabbitMqClusterManager clusterManager;
    private final HaProxyManager haProxyManager;
    private final ToxiproxyManager toxiproxyManager;
    private final RollingRestartOrchestrator restartOrchestrator;
    private final ScheduledExecutorService poller = Executors.newSingleThreadScheduledExecutor();
    private final ExecutorService backgroundExecutor = Executors.newCachedThreadPool();

    @Inject
    public AmazonMqService(StorageFactory storageFactory, EmulatorConfig config,
                           RegionResolver regionResolver, RabbitMqManager rabbitMqManager,
                           RabbitMqClusterManager clusterManager, HaProxyManager haProxyManager,
                           ToxiproxyManager toxiproxyManager, RollingRestartOrchestrator restartOrchestrator) {
        this.storage = storageFactory.create("amazonmq", "amazonmq-brokers.json",
                new TypeReference<Map<String, Broker>>() {});
        this.config = config;
        this.regionResolver = regionResolver;
        this.rabbitMqManager = rabbitMqManager;
        this.clusterManager = clusterManager;
        this.haProxyManager = haProxyManager;
        this.toxiproxyManager = toxiproxyManager;
        this.restartOrchestrator = restartOrchestrator;
    }

    /** Test-facing constructor -- cluster managers are null and never invoked (mock mode only). */
    AmazonMqService(StorageFactory storageFactory, EmulatorConfig config,
                    RegionResolver regionResolver, RabbitMqManager rabbitMqManager) {
        this(storageFactory, config, regionResolver, rabbitMqManager, null, null, null, null);
    }

    @PostConstruct
    public void init() {
        if (!config.services().amazonmq().mock()) {
            adoptClusterBrokers();
        }
        startReadinessPoller();
    }

    /**
     * On restart, re-adopt cluster broker containers (they may still be running).
     * If any node is missing, marks the broker CRITICAL_ACTION_REQUIRED and persists.
     * Toxiproxy proxies don't survive restarts, so they are always recreated.
     */
    private void adoptClusterBrokers() {
        for (Broker broker : allBrokers()) {
            if (!DEPLOYMENT_CLUSTER.equals(broker.getDeploymentMode())) {
                continue;
            }
            BrokerState state = broker.getBrokerState();
            if (state == BrokerState.DELETION_IN_PROGRESS || state == BrokerState.CREATION_FAILED) {
                continue;
            }
            String brokerId = broker.getBrokerId();
            LOG.infov("Adopting cluster broker {0} ({1}) on restart", broker.getBrokerName(), brokerId);
            try {
                boolean adopted = clusterManager.adoptCluster(broker);
                if (!adopted) {
                    LOG.warnv("Cluster broker {0} ({1}) containers missing -- marking CRITICAL_ACTION_REQUIRED",
                            broker.getBrokerName(), brokerId);
                    broker.setBrokerState(BrokerState.CRITICAL_ACTION_REQUIRED);
                    putBroker(broker);
                    continue;
                }
                // Recreate Toxiproxy proxies -- their config doesn't persist across restarts.
                try {
                    toxiproxyManager.stopProxy(broker);
                } catch (Exception ignored) {
                    // stale container ID is harmless; stopProxy already handles NotFoundException
                }
                toxiproxyManager.startProxy(broker);
                if (config.services().amazonmq().tlsEnabled()) {
                    addAmqpsEndpoints(broker);
                }
                putBroker(broker);
                LOG.infov("Cluster broker {0} ({1}) re-adopted and proxies recreated",
                        broker.getBrokerName(), brokerId);
            } catch (Exception e) {
                LOG.warnv("Failed to adopt cluster broker {0} ({1}): {2}",
                        broker.getBrokerName(), brokerId, e.getMessage());
                broker.setBrokerState(BrokerState.CRITICAL_ACTION_REQUIRED);
                putBroker(broker);
            }
        }
    }

    @PreDestroy
    public void shutdown() {
        // Container teardown is wired into EmulatorLifecycle.onStop() via
        // RabbitMqManager.stopAll() (ordered with the other container managers);
        // here we only stop the readiness poller and background executor.
        poller.shutdown();
        backgroundExecutor.shutdown();
    }

    public Broker createBroker(CreateBrokerParams params) {
        String name = params.brokerName();
        if (name == null || name.isBlank()) {
            throw new AwsException("BadRequestException", "BrokerName is required", 400);
        }
        if (!ENGINE_RABBITMQ.equals(params.engineType())) {
            throw new AwsException("BadRequestException",
                    "Only RABBITMQ EngineType is supported", 400);
        }
        String deploymentMode = params.deploymentMode() == null
                ? DEPLOYMENT_SINGLE_INSTANCE : params.deploymentMode();
        if (!DEPLOYMENT_SINGLE_INSTANCE.equals(deploymentMode)
                && !DEPLOYMENT_CLUSTER.equals(deploymentMode)) {
            throw new AwsException("BadRequestException",
                    "Unsupported DeploymentMode: " + deploymentMode, 400);
        }
        // RabbitMQ brokers require exactly one user at creation; that user becomes the
        // broker's RabbitMQ administrator (seeded into the container). This mirrors AWS,
        // which rejects CreateBroker for RabbitMQ unless exactly one user is supplied.
        List<MqUser> requestedUsers = params.users() == null ? List.of() : params.users();
        if (requestedUsers.size() != 1) {
            throw new AwsException("BadRequestException",
                    "Exactly one broker user is required for a RabbitMQ broker", 400);
        }
        MqUser admin = requestedUsers.get(0);
        if (admin.getUsername() == null || admin.getUsername().isBlank()) {
            throw new AwsException("BadRequestException", "Broker user username is required", 400);
        }
        validateUserPassword(admin.getPassword());

        if (storage.scan(k -> true).stream().anyMatch(b -> name.equals(b.getBrokerName()))) {
            throw new AwsException("ConflictException", "Broker already exists: " + name, 409);
        }

        String brokerId = "b-" + UUID.randomUUID();
        String accountId = regionResolver.getAccountId();
        String brokerArn = AwsArnUtils.Arn.of("mq", config.defaultRegion(), accountId,
                "broker:" + name + ":" + brokerId).toString();
        String engineVersion = (params.engineVersion() == null || params.engineVersion().isBlank())
                ? DEFAULT_ENGINE_VERSION : params.engineVersion();

        Broker broker = new Broker(brokerId, brokerArn, name, ENGINE_RABBITMQ,
                engineVersion, deploymentMode, params.hostInstanceType());
        broker.setAccountId(accountId);
        broker.setVolumeId(String.format("%06x", new SecureRandom().nextInt(0xFFFFFF)));
        broker.setPubliclyAccessible(params.publiclyAccessible());
        broker.setAutoMinorVersionUpgrade(params.autoMinorVersionUpgrade());
        if (params.users() != null) {
            broker.setUsers(new ArrayList<>(params.users()));
        }
        if (params.tags() != null) {
            broker.setTags(new HashMap<>(params.tags()));
        }
        if (params.maintenanceWindowStartTime() != null) {
            broker.setMaintenanceWindowStartTime(params.maintenanceWindowStartTime());
        }

        if (config.services().amazonmq().mock()) {
            // No backing container: come up immediately with synthetic endpoints.
            applyLocalEndpoints(broker);
            broker.setBrokerState(BrokerState.RUNNING);
        } else if (DEPLOYMENT_CLUSTER.equals(deploymentMode)) {
            try {
                // startCluster blocks until node 1 is ready and the cluster is formed;
                // broker goes straight to RUNNING once startCluster returns.
                clusterManager.startCluster(broker);
                haProxyManager.startProxy(broker);
                toxiproxyManager.startProxy(broker);
                if (config.services().amazonmq().tlsEnabled()) {
                    addAmqpsEndpoints(broker);
                }
                broker.setBrokerState(BrokerState.RUNNING);
            } catch (RuntimeException e) {
                broker.setBrokerState(BrokerState.CREATION_FAILED);
                storage.put(brokerId, broker);
                LOG.errorv(e, "Failed to provision cluster broker {0} ({1})", name, brokerId);
                throw new AwsException("InternalServerErrorException",
                        "Failed to provision broker " + name, 500);
            } catch (Exception e) {
                broker.setBrokerState(BrokerState.CREATION_FAILED);
                storage.put(brokerId, broker);
                LOG.errorv(e, "Failed to provision cluster broker {0} ({1})", name, brokerId);
                throw new AwsException("InternalServerErrorException",
                        "Failed to provision broker " + name, 500);
            }
        } else {
            try {
                // Start the container; the broker stays CREATION_IN_PROGRESS until
                // the readiness poller observes the management API answering.
                rabbitMqManager.startContainer(broker);
            } catch (RuntimeException e) {
                broker.setBrokerState(BrokerState.CREATION_FAILED);
                storage.put(brokerId, broker);
                // Keep the cause in the logs; don't leak internal details (or a null
                // message) into the AWS error envelope returned to the client.
                LOG.errorv(e, "Failed to provision broker {0} ({1})", name, brokerId);
                throw new AwsException("InternalServerErrorException",
                        "Failed to provision broker " + name, 500);
            }
        }

        storage.put(brokerId, broker);
        LOG.infov("Created Amazon MQ broker {0} ({1})", name, brokerId);
        return broker;
    }

    public Broker describeBroker(String brokerId) {
        return storage.get(brokerId)
                .orElseThrow(() -> new AwsException("NotFoundException",
                        "Broker not found: " + brokerId, 404));
    }

    public List<Broker> listBrokers() {
        return storage.scan(k -> true);
    }

    public void deleteBroker(String brokerId) {
        Broker broker = describeBroker(brokerId);
        if (broker.getBrokerState() == BrokerState.REBOOT_IN_PROGRESS) {
            throw new AwsException("BadRequestException",
                    "Broker " + brokerId + " cannot be deleted while reboot is in progress", 400);
        }
        broker.setBrokerState(BrokerState.DELETION_IN_PROGRESS);
        if (!config.services().amazonmq().mock()) {
            if (DEPLOYMENT_CLUSTER.equals(broker.getDeploymentMode())) {
                toxiproxyManager.stopProxy(broker);
                haProxyManager.stopProxy(broker);
                clusterManager.stopCluster(broker);
                clusterManager.removeClusterStorage(broker);
            } else {
                rabbitMqManager.stopContainer(broker);
                rabbitMqManager.removeBrokerStorage(broker);
            }
        }
        storage.delete(brokerId);
        LOG.infov("Deleted Amazon MQ broker {0}", brokerId);
    }

    public Broker rebootBroker(String brokerId) {
        Broker broker = describeBroker(brokerId);
        // AWS allows RebootBroker only on a broker in the RUNNING state. Without
        // this guard a non-RUNNING broker (e.g. CREATION_FAILED, which has no
        // backing container) would be silently promoted to RUNNING and never
        // reconciled by the readiness poller.
        if (broker.getBrokerState() != BrokerState.RUNNING) {
            throw new AwsException("BadRequestException",
                    "Broker " + brokerId + " cannot be rebooted while in state "
                            + broker.getBrokerState() + "; it must be RUNNING", 400);
        }
        if (DEPLOYMENT_CLUSTER.equals(broker.getDeploymentMode())) {
            // Rolling restart is async; performRestart sets REBOOT_IN_PROGRESS internally.
            backgroundExecutor.submit(() -> restartOrchestrator.performRestart(broker, () -> putBroker(broker)));
        }
        // SINGLE_INSTANCE: no-op -- broker stays RUNNING (no container cycling).
        return broker;
    }

    public Broker updateBroker(String brokerId, String engineVersion) {
        return updateBroker(brokerId, engineVersion, null);
    }

    public Broker updateBroker(String brokerId, String engineVersion, String maintenanceWindowStartTime) {
        Broker broker = describeBroker(brokerId);
        if (broker.getBrokerState() != BrokerState.RUNNING) {
            throw new AwsException("BadRequestException",
                    "Broker must be RUNNING to update", 400);
        }
        if (maintenanceWindowStartTime != null) {
            broker.setMaintenanceWindowStartTime(maintenanceWindowStartTime);
            putBroker(broker);
        }
        if (engineVersion != null && !engineVersion.isBlank()
                && DEPLOYMENT_CLUSTER.equals(broker.getDeploymentMode())) {
            broker.setPendingEngineVersion(engineVersion);
            if (config.services().amazonmq().maintenanceImmediate()) {
                // ponytail: full image-swap upgrade deferred to follow-up slice
                backgroundExecutor.submit(() -> restartOrchestrator.performUpgrade(
                        broker, engineVersion,
                        (nodeIndex, oldContainerId, targetVersion) -> oldContainerId,
                        () -> putBroker(broker)));
            } else {
                // Scheduler picks it up when the maintenance window opens.
                putBroker(broker);
            }
        }
        return broker;
    }

    private void applyLocalEndpoints(Broker broker) {
        BrokerInstance instance = new BrokerInstance(
                "http://localhost:15672",
                List.of("amqp://localhost:5672"),
                "localhost");
        broker.setBrokerInstances(new ArrayList<>(List.of(instance)));
    }

    /**
     * Appends amqps:// URLs to each BrokerInstance by resolving the Toxiproxy AMQPS endpoint.
     * The CA cert clients need to trust lives in the cert dir returned by AmazonMqCertificateManager.
     */
    private void addAmqpsEndpoints(Broker broker) {
        try {
            var amqpsEndpoint = toxiproxyManager.getAmqpsEndpoint(broker);
            List<BrokerInstance> instances = broker.getBrokerInstances();
            if (instances == null || instances.isEmpty()) {
                return;
            }
            // All nodes share the same Toxiproxy edge; append amqps URL to each instance.
            for (BrokerInstance instance : instances) {
                List<String> endpoints = new ArrayList<>(instance.getEndpoints());
                endpoints.add("amqps://" + amqpsEndpoint.host() + ":" + amqpsEndpoint.port());
                instance.setEndpoints(endpoints);
            }
        } catch (Exception e) {
            LOG.warnv("Failed to resolve AMQPS endpoint for broker {0}: {1}",
                    broker.getBrokerId(), e.getMessage());
        }
    }

    private void startReadinessPoller() {
        poller.scheduleAtFixedRate(() -> {
            try {
                if (config.services().amazonmq().mock()) {
                    return;
                }
                for (Broker broker : allBrokers()) {
                    BrokerState state = broker.getBrokerState();
                    if (state == BrokerState.CREATION_IN_PROGRESS
                            && !DEPLOYMENT_CLUSTER.equals(broker.getDeploymentMode())
                            && rabbitMqManager.isReady(broker)) {
                        LOG.infov("Amazon MQ broker {0} is now RUNNING", broker.getBrokerName());
                        broker.setBrokerState(BrokerState.RUNNING);
                        putBroker(broker);
                    } else if (state == BrokerState.REBOOT_IN_PROGRESS
                            && DEPLOYMENT_CLUSTER.equals(broker.getDeploymentMode())
                            && clusterManager.isClusterReady(broker)) {
                        // Rolling restart completed async; confirm all nodes healthy.
                        LOG.infov("Cluster broker {0} nodes all healthy, transitioning to RUNNING",
                                broker.getBrokerName());
                        broker.setBrokerState(BrokerState.RUNNING);
                        putBroker(broker);
                    }
                }
            } catch (Exception e) {
                LOG.error("Error in Amazon MQ readiness poller", e);
            }
        }, 1, 2, TimeUnit.SECONDS);
    }

    private List<Broker> allBrokers() {
        if (storage instanceof AccountAwareStorageBackend<Broker> aware) {
            return aware.scanAllAccounts();
        }
        return storage.scan(k -> true);
    }

    // Package-private: used by MaintenanceWindowScheduler as persist callback.
    void putBrokerInternal(Broker broker) {
        putBroker(broker);
    }

    private void putBroker(Broker broker) {
        if (broker.getBrokerState() == BrokerState.DELETION_IN_PROGRESS) {
            return;
        }
        if (broker.getAccountId() != null && storage instanceof AccountAwareStorageBackend<Broker> aware) {
            aware.putForAccount(broker.getAccountId(), broker.getBrokerId(), broker);
        } else {
            storage.put(broker.getBrokerId(), broker);
        }
    }

    // --- Users ---
    // Amazon MQ's standalone User API (CreateUser/DescribeUser/ListUsers/UpdateUser/
    // DeleteUser) applies only to ActiveMQ brokers. For RabbitMQ, AWS rejects these
    // operations and directs callers to the RabbitMQ web console. Every broker we host
    // is RabbitMQ, so they always reject. The broker's admin user is seeded once at
    // CreateBroker time; additional users are managed through the RabbitMQ console.

    public MqUser createUser(String brokerId, MqUser user) {
        throw userApiNotSupported();
    }

    public MqUser describeUser(String brokerId, String username) {
        throw userApiNotSupported();
    }

    public List<MqUser> listUsers(String brokerId) {
        throw userApiNotSupported();
    }

    public void deleteUser(String brokerId, String username) {
        throw userApiNotSupported();
    }

    private static AwsException userApiNotSupported() {
        return new AwsException("BadRequestException",
                "User management API operations do not apply to RabbitMQ brokers. "
                        + "Manage users through the RabbitMQ web console.", 400);
    }

    /**
     * Enforces Amazon MQ's broker-user password rule: at least 12 characters, at
     * least 4 unique characters, and no commas, colons, or equal signs.
     */
    private static void validateUserPassword(String password) {
        if (password == null || password.length() < 12) {
            throw new AwsException("BadRequestException",
                    "Broker user password must be at least 12 characters long", 400);
        }
        if (password.chars().distinct().count() < 4) {
            throw new AwsException("BadRequestException",
                    "Broker user password must contain at least 4 unique characters", 400);
        }
        if (password.contains(",") || password.contains(":") || password.contains("=")) {
            throw new AwsException("BadRequestException",
                    "Broker user password must not contain commas, colons, or equal signs", 400);
        }
    }
}
