package org.epics.archiverappliance.config;

import org.epics.archiverappliance.config.ApplianceLifecycle.STARTUP_SEQUENCE;
import org.epics.archiverappliance.config.ApplianceLifecycle.WAR_FILE;
import org.epics.archiverappliance.config.exception.ConfigException;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ApplianceLifecycleTest {
    @Test
    void runsPostStartupOnceAfterBecomingReady() throws ConfigException {
        AtomicInteger startups = new AtomicInteger();
        DefaultApplianceLifecycle lifecycle = new DefaultApplianceLifecycle(startups::incrementAndGet);
        ApplianceInfo localAppliance = new ApplianceInfo("test", "", "", "", "", "localhost:16670", "");
        lifecycle.configure(localAppliance, WAR_FILE.ENGINE, () -> "/test/WEB-INF");
        try {
            lifecycle.postStartup();
            assertEquals(STARTUP_SEQUENCE.ZEROTH_STATE, lifecycle.getStartupState());
            assertEquals(0, startups.get());
            assertSame(localAppliance, lifecycle.getMyApplianceInfo());
            assertEquals(WAR_FILE.ENGINE, lifecycle.getWarFile());
            assertEquals("/test/WEB-INF", lifecycle.getWebInfFolder());

            lifecycle.readyToJoin();
            lifecycle.postStartup();
            lifecycle.postStartup();
            assertTrue(lifecycle.isStartupComplete());
            assertEquals(1, startups.get());
        } finally {
            lifecycle.shutdownNow();
        }
    }

    @Test
    void doesNotReportStartupCompleteOnFailure() {
        var failure = new ConfigException("startup failed");
        DefaultApplianceLifecycle lifecycle = new DefaultApplianceLifecycle(() -> {
            throw failure;
        });
        try {
            lifecycle.readyToJoin();
            assertSame(failure, assertThrows(ConfigException.class, lifecycle::postStartup));
            assertEquals(STARTUP_SEQUENCE.POST_STARTUP_RUNNING, lifecycle.getStartupState());
            assertFalse(lifecycle.isStartupComplete());
        } finally {
            lifecycle.shutdownNow();
        }
    }

    @Test
    void shutsDownOnceInReverseHookOrderAndClosesScheduler() {
        DefaultApplianceLifecycle lifecycle = new DefaultApplianceLifecycle(() -> {});
        List<String> calls = new ArrayList<>();
        lifecycle.readyToJoin();
        var scheduled = lifecycle.scheduleAtFixedRate(() -> {}, 1, 1, TimeUnit.DAYS);
        lifecycle.addShutdownHook(() -> calls.add("first"));
        lifecycle.addFinalShutdownHook(() -> calls.add("dependency"));
        lifecycle.addShutdownHook(() -> {
            calls.add("second");
            throw new IllegalStateException("hook failed");
        });

        lifecycle.shutdownNow();
        lifecycle.shutdownNow();

        assertTrue(lifecycle.isShuttingDown());
        assertTrue(scheduled.isCancelled());
        assertEquals(List.of("second", "first", "dependency"), calls);
    }
}
