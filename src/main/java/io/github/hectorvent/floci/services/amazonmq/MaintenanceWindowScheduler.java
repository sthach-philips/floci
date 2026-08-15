package io.github.hectorvent.floci.services.amazonmq;

import io.github.hectorvent.floci.config.EmulatorConfig;
import io.github.hectorvent.floci.services.amazonmq.container.RabbitMqClusterManager;
import io.github.hectorvent.floci.services.amazonmq.model.Broker;
import io.github.hectorvent.floci.services.amazonmq.model.BrokerState;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

import java.time.DayOfWeek;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Checks every 60s whether any RUNNING CLUSTER_MULTI_AZ broker has a
 * pendingEngineVersion and an active maintenance window, and if so kicks
 * off a rolling upgrade.
 *
 * <p>Window format: ddd:hh:mm UTC (e.g. sun:02:00). A 2-hour window starting
 * at that time is considered "active".
 */
@ApplicationScoped
public class MaintenanceWindowScheduler {

    private static final Logger LOG = Logger.getLogger(MaintenanceWindowScheduler.class);
    private static final String DEPLOYMENT_CLUSTER = "CLUSTER_MULTI_AZ";

    private final AmazonMqService amazonMqService;
    private final RollingRestartOrchestrator restartOrchestrator;
    private final EmulatorConfig config;
    private final RabbitMqClusterManager clusterManager;
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

    @Inject
    public MaintenanceWindowScheduler(AmazonMqService amazonMqService,
                                      RollingRestartOrchestrator restartOrchestrator,
                                      EmulatorConfig config,
                                      RabbitMqClusterManager clusterManager) {
        this.amazonMqService = amazonMqService;
        this.restartOrchestrator = restartOrchestrator;
        this.config = config;
        this.clusterManager = clusterManager;
    }

    @PostConstruct
    public void start() {
        if (!config.services().amazonmq().maintenanceEnabled()) {
            LOG.info("AmazonMQ maintenance scheduler disabled via config");
            return;
        }
        scheduler.scheduleAtFixedRate(() -> {
            try {
                checkWindows();
            } catch (Exception e) {
                LOG.error("Error in maintenance window scheduler", e);
            }
        }, 60, 60, TimeUnit.SECONDS);
    }

    @PreDestroy
    public void stop() {
        scheduler.shutdown();
    }

    void checkWindows() {
        checkWindows(ZonedDateTime.now(ZoneOffset.UTC));
    }

    // Package-private for testing: accepts an explicit timestamp.
    void checkWindows(ZonedDateTime now) {
        if (config.services().amazonmq().mock()) {
            return;
        }
        for (Broker broker : amazonMqService.listBrokers()) {
            if (broker.getBrokerState() != BrokerState.RUNNING) {
                continue;
            }
            if (!DEPLOYMENT_CLUSTER.equals(broker.getDeploymentMode())) {
                continue;
            }
            if (broker.getPendingEngineVersion() == null) {
                continue;
            }
            String window = broker.getMaintenanceWindowStartTime();
            if (window == null || !isWindowActive(window, now)) {
                continue;
            }
            String targetVersion = broker.getPendingEngineVersion();
            LOG.infov("Maintenance window active for broker {0} ({1}), triggering upgrade to {2}",
                    broker.getBrokerName(), broker.getBrokerId(), targetVersion);
            broker.setBrokerState(BrokerState.REBOOT_IN_PROGRESS);
            broker.setPendingEngineVersion(null);
            amazonMqService.putBrokerInternal(broker);
            // ponytail: async dispatch so overlapping windows run concurrently on commonPool
            CompletableFuture.runAsync(() -> restartOrchestrator.performUpgrade(
                    broker, targetVersion,
                    (idx, cid, ver) -> clusterManager.upgradeNode(broker, idx, cid, ver),
                    () -> amazonMqService.putBrokerInternal(broker)))
                    .exceptionally(ex -> {
                        LOG.warnv("Async upgrade failed for broker {0}: {1}", broker.getBrokerId(), ex.getMessage());
                        return null;
                    });
        }
    }

    /**
     * Returns true when {@code now} falls within the 2-hour window starting at
     * the parsed ddd:hh:mm. The window is inclusive on start, exclusive on end.
     */
    static boolean isWindowActive(String window, ZonedDateTime now) {
        // format: ddd:hh:mm
        String[] parts = window.split(":");
        if (parts.length != 3) {
            return false;
        }
        DayOfWeek day = parseDayOfWeek(parts[0]);
        if (day == null) {
            return false;
        }
        int hour;
        int minute;
        try {
            hour = Integer.parseInt(parts[1]);
            minute = Integer.parseInt(parts[2]);
        } catch (NumberFormatException e) {
            return false;
        }

        DayOfWeek nowDay = now.getDayOfWeek();
        int nowMinuteOfDay = now.getHour() * 60 + now.getMinute();
        int windowStartMinute = hour * 60 + minute;
        int windowEndMinute = windowStartMinute + 120; // 2-hour window

        if (windowEndMinute < 1440) {
            // window fits within a single day
            return nowDay == day && nowMinuteOfDay >= windowStartMinute && nowMinuteOfDay < windowEndMinute;
        } else {
            // window spans midnight
            int overflow = windowEndMinute - 1440;
            DayOfWeek nextDay = day.plus(1);
            if (nowDay == day && nowMinuteOfDay >= windowStartMinute) {
                return true;
            }
            if (nowDay == nextDay && nowMinuteOfDay < overflow) {
                return true;
            }
            return false;
        }
    }

    private static DayOfWeek parseDayOfWeek(String abbrev) {
        return switch (abbrev.toLowerCase()) {
            case "mon" -> DayOfWeek.MONDAY;
            case "tue" -> DayOfWeek.TUESDAY;
            case "wed" -> DayOfWeek.WEDNESDAY;
            case "thu" -> DayOfWeek.THURSDAY;
            case "fri" -> DayOfWeek.FRIDAY;
            case "sat" -> DayOfWeek.SATURDAY;
            case "sun" -> DayOfWeek.SUNDAY;
            default -> null;
        };
    }
}
