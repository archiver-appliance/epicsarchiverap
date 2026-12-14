/*******************************************************************************
 * Copyright (c) 2011 The Board of Trustees of the Leland Stanford Junior University
 * as Operator of the SLAC National Accelerator Laboratory.
 * Copyright (c) 2011 Brookhaven National Laboratory.
 * EPICS archiver appliance is distributed subject to a Software License Agreement found
 * in file LICENSE that is included with this distribution.
 *******************************************************************************/
package org.epics.archiverappliance.config;

import com.google.common.eventbus.AsyncEventBus;
import com.google.common.eventbus.EventBus;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.epics.archiverappliance.common.TimeUtils;
import org.epics.archiverappliance.config.exception.ConfigException;

import java.net.InetAddress;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/** Owns the lifecycle of one appliance webapp; the composition root supplies its startup work. */
final class DefaultApplianceLifecycle implements ApplianceLifecycle {
    private static final Logger logger = LogManager.getLogger(DefaultApplianceLifecycle.class);

    @FunctionalInterface
    interface StartupAction {
        void run() throws ConfigException;
    }

    private final StartupAction startupAction;
    private final long appserverStartEpochSeconds = TimeUtils.getCurrentEpochSeconds();
    private final ScheduledExecutorService startupExecutor =
            Executors.newSingleThreadScheduledExecutor(r -> new Thread(r, "Startup executor"));
    private final ExecutorService eventBusExecutor = Executors.newSingleThreadExecutor(r -> new Thread(r, "Event bus"));
    private final EventBus eventBus = new AsyncEventBus(eventBusExecutor);
    private final AtomicReference<STARTUP_SEQUENCE> startupState = new AtomicReference<>(STARTUP_SEQUENCE.ZEROTH_STATE);
    private final Deque<Runnable> shutdownHooks = new ArrayDeque<>();
    private volatile boolean shuttingDown;

    private ApplianceInfo applianceInfo;
    private WAR_FILE warFile = WAR_FILE.MGMT;
    private Supplier<String> webInfFolder = () -> null;

    DefaultApplianceLifecycle(StartupAction startupAction) {
        this.startupAction = startupAction;
    }

    static ApplianceInfo resolveLocalAppliance(Map<String, ApplianceInfo> appliances) throws ConfigException {
        String identity;
        try {
            identity = System.getProperty(ARCHAPPL_MYIDENTITY);
            if (identity == null) {
                identity = System.getenv(ARCHAPPL_MYIDENTITY);
            }
            if (identity == null) {
                identity = InetAddress.getLocalHost().getCanonicalHostName();
            }
        } catch (Exception ex) {
            throw new ConfigException("Cannot determine this appliance's identity using " + ARCHAPPL_MYIDENTITY, ex);
        }
        ApplianceInfo localAppliance = appliances.get(identity);
        if (localAppliance == null) {
            throw new ConfigException("Unable to determine applianceinfo using identity " + identity);
        }
        logger.info("My identity is {} and my mgmt URL is {}", identity, localAppliance.getMgmtURL());
        return localAppliance;
    }

    void configure(ApplianceInfo applianceInfo, WAR_FILE warFile, Supplier<String> webInfFolder) {
        this.applianceInfo = applianceInfo;
        this.warFile = warFile;
        this.webInfFolder = webInfFolder;
    }

    void readyToJoin() {
        registerExecutorShutdown();
        startupState.set(STARTUP_SEQUENCE.READY_TO_JOIN_APPLIANCE);
    }

    /** Test fixtures supply an already-started set of collaborators. */
    void startWithInitializedComponents() {
        registerExecutorShutdown();
        startupState.set(STARTUP_SEQUENCE.STARTUP_COMPLETE);
    }

    private void registerExecutorShutdown() {
        addShutdownHook(() -> shutdownAndAwait(startupExecutor, "Startup executor"));
        addShutdownHook(() -> shutdownAndAwait(eventBusExecutor, "Event bus"));
    }

    void schedule(Runnable action, long delay, TimeUnit unit) {
        startupExecutor.schedule(action, delay, unit);
    }

    ScheduledFuture<?> scheduleAtFixedRate(Runnable action, long delay, long period, TimeUnit unit) {
        return startupExecutor.scheduleAtFixedRate(action, delay, period, unit);
    }

    @Override
    public void postStartup() throws ConfigException {
        if (!startupState.compareAndSet(
                STARTUP_SEQUENCE.READY_TO_JOIN_APPLIANCE, STARTUP_SEQUENCE.POST_STARTUP_RUNNING)) {
            logger.info("Webapp {} is not in the correct state for postStartup: {}", warFile, startupState.get());
            return;
        }
        logger.info("Post startup for {}", warFile);
        startupAction.run();
        startupState.set(STARTUP_SEQUENCE.STARTUP_COMPLETE);
        logger.info("Start complete for webapp {}", warFile);
    }

    @Override
    public ApplianceInfo getMyApplianceInfo() {
        return applianceInfo;
    }

    @Override
    public WAR_FILE getWarFile() {
        return warFile;
    }

    @Override
    public String getWebInfFolder() {
        return webInfFolder.get();
    }

    @Override
    public STARTUP_SEQUENCE getStartupState() {
        return startupState.get();
    }

    @Override
    public boolean isStartupComplete() {
        return getStartupState() == STARTUP_SEQUENCE.STARTUP_COMPLETE;
    }

    @Override
    public long getTimeOfAppserverStartup() {
        return appserverStartEpochSeconds;
    }

    @Override
    public EventBus getEventBus() {
        return eventBus;
    }

    @Override
    public boolean isShuttingDown() {
        return shuttingDown;
    }

    @Override
    public synchronized void addShutdownHook(Runnable runnable) {
        shutdownHooks.addFirst(runnable);
    }

    /** Register cleanup for a dependency that must outlive the other shutdown hooks. */
    synchronized void addFinalShutdownHook(Runnable runnable) {
        shutdownHooks.addLast(runnable);
    }

    @Override
    public void shutdownNow() {
        Deque<Runnable> hooks;
        synchronized (this) {
            if (shuttingDown) {
                return;
            }
            shuttingDown = true;
            hooks = new ArrayDeque<>(shutdownHooks);
            shutdownHooks.clear();
        }
        for (Runnable hook : hooks) {
            try {
                hook.run();
            } catch (Throwable t) {
                logger.warn("Exception shutting down service using shutdown hook " + hook, t);
            }
        }
        // Also release the executors if bootstrap failed before registering their hooks.
        if (!eventBusExecutor.isShutdown()) {
            shutdownAndAwait(eventBusExecutor, "Event bus");
        }
        if (!startupExecutor.isShutdown()) {
            shutdownAndAwait(startupExecutor, "Startup executor");
        }
    }

    private static void shutdownAndAwait(ExecutorService executor, String name) {
        executor.shutdown();
        try {
            if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                logger.warn("Executor {} did not terminate within 10s; forcing shutdown", name);
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
