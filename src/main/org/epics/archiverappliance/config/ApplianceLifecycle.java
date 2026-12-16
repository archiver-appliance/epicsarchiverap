/*******************************************************************************
 * Copyright (c) 2011 The Board of Trustees of the Leland Stanford Junior University
 * as Operator of the SLAC National Accelerator Laboratory.
 * Copyright (c) 2011 Brookhaven National Laboratory.
 * EPICS archiver appliance is distributed subject to a Software License Agreement found
 * in file LICENSE that is included with this distribution.
 *******************************************************************************/
package org.epics.archiverappliance.config;

import com.google.common.eventbus.EventBus;
import org.epics.archiverappliance.config.exception.ConfigException;

/**
 * The local appliance's identity and webapp lifecycle. Cluster membership, servlet
 * bootstrap, and component runtime state are owned outside this concern.
 */
public interface ApplianceLifecycle {
    /** System property or environment variable selecting the local entry in appliances.xml. */
    String ARCHAPPL_MYIDENTITY = "ARCHAPPL_MYIDENTITY";

    enum STARTUP_SEQUENCE {
        ZEROTH_STATE,
        READY_TO_JOIN_APPLIANCE,
        POST_STARTUP_RUNNING,
        STARTUP_COMPLETE
    }

    enum WAR_FILE {
        MGMT,
        RETRIEVAL,
        ETL,
        ENGINE
    }

    /** The configured identity and endpoints of the local appliance. */
    ApplianceInfo getMyApplianceInfo();

    WAR_FILE getWarFile();

    /** The deployed webapp's WEB-INF path. */
    String getWebInfFolder();

    /** Run the second phase of startup when this webapp is ready to join the appliance. */
    void postStartup() throws ConfigException;

    STARTUP_SEQUENCE getStartupState();

    boolean isStartupComplete();

    /** Approximate webapp startup time in epoch seconds. */
    long getTimeOfAppserverStartup();

    /** The local event bus, whose executor is shut down with this webapp. */
    EventBus getEventBus();

    boolean isShuttingDown();

    /** Register a hook to run during shutdown, in reverse order of registration. */
    void addShutdownHook(Runnable runnable);

    void shutdownNow();
}
