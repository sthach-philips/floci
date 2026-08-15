package io.github.hectorvent.floci.services.amazonmq;

import io.github.hectorvent.floci.config.EmulatorConfig;
import io.github.hectorvent.floci.services.amazonmq.container.RabbitMqClusterManager;
import io.github.hectorvent.floci.services.amazonmq.model.Broker;
import io.github.hectorvent.floci.services.amazonmq.model.BrokerState;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.DayOfWeek;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class MaintenanceWindowSchedulerTest {

    private AmazonMqService amazonMqService;
    private RollingRestartOrchestrator restartOrchestrator;
    private EmulatorConfig config;
    private EmulatorConfig.ServicesConfig servicesConfig;
    private EmulatorConfig.AmazonMqServiceConfig mqConfig;
    private RabbitMqClusterManager clusterManager;
    private MaintenanceWindowScheduler scheduler;

    @BeforeEach
    void setUp() {
        amazonMqService = mock(AmazonMqService.class);
        restartOrchestrator = mock(RollingRestartOrchestrator.class);
        config = mock(EmulatorConfig.class);
        servicesConfig = mock(EmulatorConfig.ServicesConfig.class);
        mqConfig = mock(EmulatorConfig.AmazonMqServiceConfig.class);
        clusterManager = mock(RabbitMqClusterManager.class);

        when(config.services()).thenReturn(servicesConfig);
        when(servicesConfig.amazonmq()).thenReturn(mqConfig);
        when(mqConfig.mock()).thenReturn(false);

        scheduler = new MaintenanceWindowScheduler(amazonMqService, restartOrchestrator, config, clusterManager);
    }

    private Broker clusterBroker(String window, String pendingVersion) {
        Broker b = new Broker("b-1", "arn:aws:mq:us-east-1:000:broker:test:b-1",
                "test", "RABBITMQ", "3.12", "CLUSTER_MULTI_AZ", "mq.m5.large");
        b.setBrokerState(BrokerState.RUNNING);
        b.setMaintenanceWindowStartTime(window);
        b.setPendingEngineVersion(pendingVersion);
        b.setContainerIds(new ArrayList<>(List.of("c1", "c2", "c3")));
        return b;
    }

    /** Returns a ZonedDateTime at the given day/hour/minute UTC anchored to 2024-01-01 (Monday). */
    private ZonedDateTime utc(DayOfWeek day, int hour, int minute) {
        int daysFromMonday = day.getValue() - DayOfWeek.MONDAY.getValue();
        return ZonedDateTime.of(2024, 1, 1 + daysFromMonday, hour, minute, 0, 0, ZoneOffset.UTC);
    }

    @Test
    void upgradeTriggeredWhenWindowActiveAndPendingVersionSet() {
        Broker broker = clusterBroker("mon:02:00", "3.13");
        when(amazonMqService.listBrokers()).thenReturn(List.of(broker));

        // 02:30 Monday is inside the mon:02:00 window (02:00-04:00)
        scheduler.checkWindows(utc(DayOfWeek.MONDAY, 2, 30));

        verify(restartOrchestrator, timeout(2000)).performUpgrade(eq(broker), eq("3.13"), any(), any());
    }

    @Test
    void twoBrokersInWindowBothUpgradedConcurrently() {
        Broker broker1 = clusterBroker("mon:02:00", "3.13");
        Broker broker2 = clusterBroker("mon:02:00", "3.13");
        when(amazonMqService.listBrokers()).thenReturn(List.of(broker1, broker2));

        scheduler.checkWindows(utc(DayOfWeek.MONDAY, 2, 30));

        // state transitions are synchronous -- assertable immediately
        assertEquals(BrokerState.REBOOT_IN_PROGRESS, broker1.getBrokerState());
        assertEquals(BrokerState.REBOOT_IN_PROGRESS, broker2.getBrokerState());

        // performUpgrade is dispatched async on commonPool
        verify(restartOrchestrator, timeout(2000)).performUpgrade(eq(broker1), eq("3.13"), any(), any());
        verify(restartOrchestrator, timeout(2000)).performUpgrade(eq(broker2), eq("3.13"), any(), any());
    }

    @Test
    void upgradeNotTriggeredWhenWindowNotActive() {
        Broker broker = clusterBroker("mon:02:00", "3.13");
        when(amazonMqService.listBrokers()).thenReturn(List.of(broker));

        // 04:30 Monday is outside the mon:02:00 window (02:00-04:00)
        scheduler.checkWindows(utc(DayOfWeek.MONDAY, 4, 30));

        verifyNoInteractions(restartOrchestrator);
    }

    @Test
    void upgradeNotTriggeredWhenNoPendingVersion() {
        Broker broker = clusterBroker("mon:02:00", null);
        when(amazonMqService.listBrokers()).thenReturn(List.of(broker));

        scheduler.checkWindows(utc(DayOfWeek.MONDAY, 2, 30));

        verifyNoInteractions(restartOrchestrator);
    }

    @Test
    void upgradeNotTriggeredWhenBrokerNotRunning() {
        Broker broker = clusterBroker("mon:02:00", "3.13");
        broker.setBrokerState(BrokerState.REBOOT_IN_PROGRESS);
        when(amazonMqService.listBrokers()).thenReturn(List.of(broker));

        scheduler.checkWindows(utc(DayOfWeek.MONDAY, 2, 30));

        verifyNoInteractions(restartOrchestrator);
    }

    @Test
    void upgradeNotTriggeredWhenBrokerIsNotCluster() {
        Broker broker = new Broker("b-2", "arn:aws:mq:us-east-1:000:broker:single:b-2",
                "single", "RABBITMQ", "3.12", "SINGLE_INSTANCE", "mq.t3.micro");
        broker.setBrokerState(BrokerState.RUNNING);
        broker.setMaintenanceWindowStartTime("mon:02:00");
        broker.setPendingEngineVersion("3.13");
        when(amazonMqService.listBrokers()).thenReturn(List.of(broker));

        scheduler.checkWindows(utc(DayOfWeek.MONDAY, 2, 30));

        verifyNoInteractions(restartOrchestrator);
    }

    @Test
    void upgradeNotTriggeredInMockMode() {
        when(mqConfig.mock()).thenReturn(true);
        Broker broker = clusterBroker("mon:02:00", "3.13");
        when(amazonMqService.listBrokers()).thenReturn(List.of(broker));

        scheduler.checkWindows(utc(DayOfWeek.MONDAY, 2, 30));

        verifyNoInteractions(restartOrchestrator);
    }

    // --- isWindowActive unit tests ---

    @Test
    void windowActiveAtExactStart() {
        assertTrue(MaintenanceWindowScheduler.isWindowActive("mon:02:00",
                utc(DayOfWeek.MONDAY, 2, 0)));
    }

    @Test
    void windowActiveWithinTwoHours() {
        assertTrue(MaintenanceWindowScheduler.isWindowActive("wed:04:30",
                utc(DayOfWeek.WEDNESDAY, 5, 15)));
    }

    @Test
    void windowInactiveAfterTwoHours() {
        assertFalse(MaintenanceWindowScheduler.isWindowActive("wed:04:30",
                utc(DayOfWeek.WEDNESDAY, 6, 30)));
    }

    @Test
    void windowInactiveOnWrongDay() {
        assertFalse(MaintenanceWindowScheduler.isWindowActive("fri:02:00",
                utc(DayOfWeek.MONDAY, 2, 30)));
    }

    @Test
    void windowSpanningMidnight() {
        // sun:23:00 -> window is 23:00-01:00 UTC next day (mon)
        assertTrue(MaintenanceWindowScheduler.isWindowActive("sun:23:00",
                utc(DayOfWeek.MONDAY, 0, 30)));
        assertTrue(MaintenanceWindowScheduler.isWindowActive("sun:23:00",
                utc(DayOfWeek.SUNDAY, 23, 59)));
        assertFalse(MaintenanceWindowScheduler.isWindowActive("sun:23:00",
                utc(DayOfWeek.MONDAY, 1, 0)));
    }

    @Test
    void invalidWindowFormatReturnsFalse() {
        ZonedDateTime t = utc(DayOfWeek.MONDAY, 2, 0);
        assertFalse(MaintenanceWindowScheduler.isWindowActive("badformat", t));
        assertFalse(MaintenanceWindowScheduler.isWindowActive("xyz:02:00", t));
        assertFalse(MaintenanceWindowScheduler.isWindowActive("mon:xx:00", t));
    }
}
