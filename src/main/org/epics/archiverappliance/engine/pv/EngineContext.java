/*******************************************************************************
 * Copyright (c) 2011 The Board of Trustees of the Leland Stanford Junior University
 * as Operator of the SLAC National Accelerator Laboratory.
 * Copyright (c) 2011 Brookhaven National Laboratory.
 * EPICS archiver appliance is distributed subject to a Software License Agreement found
 * in file LICENSE that is included with this distribution.
 *******************************************************************************/
package org.epics.archiverappliance.engine.pv;

import com.google.common.eventbus.Subscribe;
import gov.aps.jca.Channel;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.epics.archiverappliance.StoragePlugin;
import org.epics.archiverappliance.common.TimeUtils;
import org.epics.archiverappliance.config.ApplianceInfo;
import org.epics.archiverappliance.config.ApplianceLifecycle;
import org.epics.archiverappliance.config.ApplianceLifecycle.WAR_FILE;
import org.epics.archiverappliance.config.ArchDBRTypes;
import org.epics.archiverappliance.config.ConfigService;
import org.epics.archiverappliance.config.ConfigService.CachedPVCounts;
import org.epics.archiverappliance.config.ConfigService.EAABulkOperation;
import org.epics.archiverappliance.config.MetaInfo;
import org.epics.archiverappliance.config.PVNames;
import org.epics.archiverappliance.config.PVTypeInfo;
import org.epics.archiverappliance.config.PVTypeInfoEvent;
import org.epics.archiverappliance.config.PVTypeInfoEvent.ChangeType;
import org.epics.archiverappliance.config.StoragePluginURLParser;
import org.epics.archiverappliance.config.UserSpecifiedSamplingParams;
import org.epics.archiverappliance.config.exception.ConfigException;
import org.epics.archiverappliance.config.pubsub.PubSubEvent;
import org.epics.archiverappliance.engine.ArchiveEngine;
import org.epics.archiverappliance.engine.metadata.MetaCompletedListener;
import org.epics.archiverappliance.engine.metadata.MetaGet;
import org.epics.archiverappliance.engine.model.ArchiveChannel;
import org.epics.archiverappliance.engine.writer.WriterRunnable;
import org.epics.archiverappliance.mgmt.policy.PolicyConfig.SamplingMethod;
import org.epics.archiverappliance.utils.ui.GetUrlContent;
import org.epics.archiverappliance.utils.ui.JSONDecoder;
import org.epics.archiverappliance.utils.ui.JSONEncoder;
import org.epics.pva.client.PVAClient;
import org.json.simple.JSONObject;
import org.json.simple.JSONValue;

import java.io.IOException;
import java.time.Instant;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/***
 * the context for the Archiver Engine
 * @author Luofeng Li
 *
 */
public class EngineContext {
    private static final Logger logger = LogManager.getLogger(EngineContext.class.getName());
    private static final Logger configlogger = LogManager.getLogger("config." + EngineContext.class.getName());

    private static double MAXIMUM_DISCONNECTED_CHANNEL_PERCENTAGE_BEFORE_STARTING_METACHANNELS = 5.0;
    private static int METACHANNELS_TO_START_AT_A_TIME = 10000;

    /** writing thread to write samplebuffer to protocol buffer */
    private final WriterRunnable writer;
    /**is the write thread started or not*/
    private boolean isWriteThreadStarted = false;
    /**the thread pool to schedule all the runnable of the engine*/
    private ScheduledThreadPoolExecutor scheduler = null;
    /**the writing period*/
    private double write_period;
    /**the channel list of channels for  all pvs,but  without the channels created for the meta fields*/
    private final ConcurrentHashMap<String, ArchiveChannel> channelList;

    /**the command thread for all  pvs*/
    private JCACommandThread[] command_threads = null;

    private PVAClient pvaClient;

    /** total wall-clock seconds consumed by write cycles */
    private double totalTimeConsumedByWriter;
    /** total sum of per-channel I/O seconds across all write cycles */
    private double totalChannelIOTimeConsumedByWriter;
    /** total channels written summed across all write cycles */
    private long totalChannelsWritten = 0;
    /** number of completed write cycles */
    private long countOfWrittingByWriter = 0;
    /** number of write cycles skipped due to backpressure (prior cycle still running) */
    private long skippedWriteCycles = 0;
    /**the list of pvs controlling other pvs*/
    private final ConcurrentHashMap<String, ControllingPV> controlingPVList =
            new ConcurrentHashMap<String, ControllingPV>();

    private final ApplianceLifecycle lifecycle;
    private final ConfigService configService;
    private final String myIdentity;

    /** A scheduler for all the SCAN PV's in the archiver. */
    private ScheduledThreadPoolExecutor scanScheduler;
    /** A scheduled thread pool executor misc tasks - these tasks can take an unspecified amount of time. */
    private ScheduledThreadPoolExecutor miscTasksScheduler;

    /**
     * On disconnects, we add tasks that wait for this timeout to convert reconnects into ca searches into pause resumes.
     * Ideally, Channel Access is supposed to take care of this but occasionally, we do see connections not reconnecting for a long time.
     * This tries to address that problem.
     */
    private int disconnectCheckTimeoutInSeconds = 20 * 60;

    /**
     * The disconnectChecker thread runs in this time frame.
     * Note this controls both the connect/disconnect checks and the metafields connection initiations.
     */
    private int disconnectCheckerPeriodInSeconds = 20 * 60;

    private ScheduledFuture<?> disconnectFuture = null;

    private double sampleBufferCapacityAdjustment = 1.0;

    private int writeThreadCount = 0;

    /***
     *
     * @return the list of pvs controlling other pvs
     */
    public ConcurrentHashMap<String, ControllingPV> getControlingPVList() {
        return controlingPVList;
    }
    /**
     * Record the outcome of a completed write cycle.
     * @param wallClockSeconds  elapsed wall-clock seconds for the full cycle
     * @param totalChannelIOSeconds  sum of per-channel I/O seconds across all channels written
     * @param channelsWritten  number of channels that had data to write this cycle
     */
    public void recordWriteCycle(double wallClockSeconds, double totalChannelIOSeconds, int channelsWritten) {
        countOfWrittingByWriter++;
        totalTimeConsumedByWriter += wallClockSeconds;
        totalChannelIOTimeConsumedByWriter += totalChannelIOSeconds;
        totalChannelsWritten += channelsWritten;
    }

    /** Record a write cycle that was skipped because the prior cycle was still running. */
    public void recordSkippedWriteCycle() {
        skippedWriteCycles++;
    }

    /** @return average write-cycle wall-clock time in seconds */
    public double getAverageSecondsConsumedByWriter() {
        if (countOfWrittingByWriter == 0) return 0;
        return totalTimeConsumedByWriter / countOfWrittingByWriter;
    }

    /** @return average sum of per-channel I/O seconds per write cycle (equivalent sequential load) */
    public double getAverageTotalChannelIOSeconds() {
        if (countOfWrittingByWriter == 0) return 0;
        return totalChannelIOTimeConsumedByWriter / countOfWrittingByWriter;
    }

    /** @return average number of channels written per write cycle */
    public double getAverageChannelsWrittenPerCycle() {
        if (countOfWrittingByWriter == 0) return 0;
        return (double) totalChannelsWritten / countOfWrittingByWriter;
    }

    /** @return total number of write cycles skipped due to backpressure */
    public long getSkippedWriteCycles() {
        return skippedWriteCycles;
    }

    /** @return Maximum concurrent channel writes per cycle; 0 means unlimited. */
    public int getWriteThreadCount() {
        return writeThreadCount;
    }

    /**
     * This EngineContext should always be singleton
     * @param configService the config service to initialize the engine context
     */
    public EngineContext(final ConfigService configService) throws ConfigException {
        String commandThreadCountVarName = "org.epics.archiverappliance.engine.epics.commandThreadCount";
        String commandThreadCountStr =
                configService.getInstallationProperties().getProperty(commandThreadCountVarName, "10");
        configlogger.info("Creating " + commandThreadCountStr + " command threads as specified by "
                + commandThreadCountVarName + " in archappl.properties");
        int commandThreadCount = Integer.parseInt(commandThreadCountStr);
        command_threads = new JCACommandThread[commandThreadCount];
        System.getProperties().setProperty("jca.use_env", "true");
        for (int threadNum = 0; threadNum < command_threads.length; threadNum++) {
            command_threads[threadNum] = new JCACommandThread(threadNum);
            command_threads[threadNum].start();
        }

        MAXIMUM_DISCONNECTED_CHANNEL_PERCENTAGE_BEFORE_STARTING_METACHANNELS = Double.parseDouble(configService
                .getInstallationProperties()
                .getProperty(
                        "org.epics.archiverappliance.engine.maximum_disconnected_channel_percentage_before_starting_metachannels",
                        Double.toString(MAXIMUM_DISCONNECTED_CHANNEL_PERCENTAGE_BEFORE_STARTING_METACHANNELS)));
        METACHANNELS_TO_START_AT_A_TIME = Integer.parseInt(configService
                .getInstallationProperties()
                .getProperty(
                        "org.epics.archiverappliance.engine.metachannels_to_start_at_a_time",
                        Integer.toString(METACHANNELS_TO_START_AT_A_TIME)));
        configlogger.info("Starting metachannels after "
                + (100.0 - MAXIMUM_DISCONNECTED_CHANNEL_PERCENTAGE_BEFORE_STARTING_METACHANNELS)
                + "% of channels have connected. We'll start metachannels " + METACHANNELS_TO_START_AT_A_TIME
                + " at a time");

        String writeThreadCountName = "org.epics.archiverappliance.engine.epics.writeThreadCount";
        String writeThreadCountStr = configService.getInstallationProperties().getProperty(writeThreadCountName, "0");
        this.writeThreadCount = Integer.parseInt(writeThreadCountStr);
        configlogger.info("Write concurrency limit: " + writeThreadCountStr + " (0=unlimited) as specified by "
                + writeThreadCountName + " in archappl.properties");

        writer = new WriterRunnable(configService);
        channelList = new ConcurrentHashMap<String, ArchiveChannel>();
        logger.debug("Registering EngineContext for events");
        this.configService = configService;
        this.lifecycle = configService.getApplianceLifecycle();
        this.myIdentity = lifecycle.getMyApplianceInfo().getIdentity();
        lifecycle.getEventBus().register(this);

        String scanThreadCountName = "org.epics.archiverappliance.engine.epics.scanThreadCount";
        String scanThreadCountStr = configService.getInstallationProperties().getProperty(scanThreadCountName, "1");
        configlogger.info("Creating " + scanThreadCountStr + " scan threads as specified by " + scanThreadCountName
                + " in archappl.properties");
        int scanThreadCount = Integer.parseInt(scanThreadCountStr);

        // Start the scan thread
        scanScheduler = new ScheduledThreadPoolExecutor(scanThreadCount, r -> new Thread(r, "The SCAN scheduler."));

        lifecycle.addShutdownHook(() -> {
            logger.info("the archive engine will shutdown");
            try {

                if (scheduler != null) {
                    scheduler.shutdown();
                }

                // The shutdown hook can run more than once; tolerate an already-shutdown engine.
                if (scanScheduler != null) {
                    scanScheduler.shutdown();
                    scanScheduler = null;
                }

                for (Entry<String, ArchiveChannel> channelentry : channelList.entrySet()) {
                    ArchiveChannel channeltemp = channelentry.getValue();
                    channeltemp.shutdownMetaChannels();
                    channeltemp.stop();
                }

                writer.flushBuffer();
                writer.shutdown();
                channelList.clear();

                // stop the controlling pv

                for (String pvName : controlingPVList.keySet()) {
                    controlingPVList.get(pvName).stop();
                }

                controlingPVList.clear();

                if (pvaClient != null) {
                    int pvaClientIdentity = System.identityHashCode(pvaClient);
                    pvaClient.close();
                    logger.info("Closed shared PVA client {}", pvaClientIdentity);
                    pvaClient = null;
                }

                scheduler = null;
                isWriteThreadStarted = false;
                for (JCACommandThread commandThread : command_threads) {
                    commandThread.shutdown();
                }

            } catch (Exception e) {
                logger.error("Exception when execuing ShutdownHook inconfigservice", e);
            }

            logger.info("the archive engine has been shutdown");
        });

        if (configService.getInstallationProperties() != null) {
            try {
                String disConnStr = configService
                        .getInstallationProperties()
                        .getProperty(
                                "org.epics.archiverappliance.engine.util.EngineContext.disconnectCheckTimeoutInMinutes",
                                "10");
                if (disConnStr != null) {
                    this.disconnectCheckTimeoutInSeconds = Integer.parseInt(disConnStr);
                    logger.debug("Setting disconnectCheckTimeoutInMinutes to " + this.disconnectCheckTimeoutInSeconds);
                }
            } catch (Throwable t) {
                logger.error("Exception initializing disconnectCheckTimeoutInMinutes", t);
            }
        }

        startMiscTasksScheduler(configService);

        boolean allContextsHaveBeenInitialized = false;
        for (int loopcount = 0; loopcount < 60 && !allContextsHaveBeenInitialized; loopcount++) {
            allContextsHaveBeenInitialized = true;
            for (int threadNum = 0; threadNum < command_threads.length; threadNum++) {
                if (!this.command_threads[threadNum].hasContextBeenInitialized()) {
                    logger.debug("Waiting for all contexts to be initialized " + threadNum);
                    allContextsHaveBeenInitialized = false;
                    try {
                        Thread.sleep(1000);
                    } catch (InterruptedException e) {
                    }
                    break;
                }
            }
        }

        this.iniV4ChannelProvidert();

        this.sampleBufferCapacityAdjustment = Double.parseDouble(configService
                .getInstallationProperties()
                .getProperty("org.epics.archiverappliance.config.PVTypeInfo.sampleBufferCapacityAdjustment", "1.0"));
        logger.debug("Buffer capacity adjustment is " + this.sampleBufferCapacityAdjustment);
    }

    /**
     * Start up the scheduler for misc tasks.
     * @param configService
     */
    private void startMiscTasksScheduler(final ConfigService configService) {
        miscTasksScheduler = new ScheduledThreadPoolExecutor(1, r -> new Thread(r, "Engine scheduler for misc tasks."));

        lifecycle.addShutdownHook(() -> {
            logger.info("Shutting down the engine scheduler for misc tasks.");
            miscTasksScheduler.shutdown();
        });

        // Add an assertion in case we accidentally set this to 0 from the props file.
        assert (disconnectCheckerPeriodInSeconds > 0);
        logger.info("Running the disconnect checker every {} seconds", disconnectCheckerPeriodInSeconds);
        disconnectFuture = miscTasksScheduler.scheduleAtFixedRate(
                new DisconnectChecker(configService),
                disconnectCheckerPeriodInSeconds,
                disconnectCheckerPeriodInSeconds,
                TimeUnit.SECONDS);
        logger.info("Starting the DisconnectChecker with an initial delay of {}", disconnectCheckerPeriodInSeconds);

        // Add a task to update the metadata fields for each PV
        // We start this at a well known time; this code was previously suspected of a small memory leak.
        // Need to make sure this leak is no more.
        long currentEpochSeconds = TimeUtils.getCurrentEpochSeconds();
        // Start the metadata updates tomorrow afternoon; doesn't really matter what time; minimze impact with ETL etc
        long tomorrowAfternoon = ((currentEpochSeconds / (24 * 60 * 60)) + 1) * 24 * 60 * 60 + 22 * 60 * 60;
        logger.info("Starting the metadata updater from " + TimeUtils.convertToHumanReadableString(tomorrowAfternoon));
        miscTasksScheduler.scheduleAtFixedRate(
                new MetadataUpdater(), tomorrowAfternoon - currentEpochSeconds, 24 * 60 * 60, TimeUnit.SECONDS);
    }

    public JCACommandThread getJCACommandThread(int jcaCommandThreadId) {
        return this.command_threads[jcaCommandThreadId];
    }

    /**
     * Use this to assign JCA command threads to PV's
     * @param pvName The name of PV
     * @param iocHostName Note this can and will often be null.
     * @return threadId  &emsp;
     */
    public int assignJCACommandThread(String pvName, String iocHostName) {
        String pvNameOnly = pvName.split("\\.")[0];
        ArchiveChannel channel = this.channelList.get(pvNameOnly);
        if (channel != null) {
            // Note this is expected for metachannels but not for main channels.
            if (pvName.equals(pvNameOnly)) {
                logger.debug(
                        "We seem to have a channel already for " + pvName + ". Returning its JCA Command thread id.");
            }
            return channel.getJCACommandThreadID();
        }
        return Math.abs(pvNameOnly.hashCode()) % command_threads.length;
    }

    public boolean doesChannelContextMatchThreadContext(Channel channel, int jcaCommandThreadId) {
        return this.command_threads[jcaCommandThreadId].doesChannelContextMatchThreadContext(channel);
    }

    /**
     *
     * @return the channel list of pvs, without the pvs for meta fields
     */
    public ConcurrentHashMap<String, ArchiveChannel> getChannelList() {
        return channelList;
    }

    /**
     *
     * @return  the scheduler for the whole engine
     */
    public ScheduledThreadPoolExecutor getScheduler() {
        if (scheduler == null)
            scheduler = (ScheduledThreadPoolExecutor)
                    Executors.newScheduledThreadPool(1, r -> new Thread(r, "Scheduler for the whole engine"));
        return scheduler;
    }

    /**
     * Get the scheduler used for SCAN PV's
     * @return scanScheduler  &emsp;
     */
    public ScheduledThreadPoolExecutor getScanScheduler() {
        return scanScheduler;
    }

    /**
     *
     * @return the WriterRunnable for the engines
     */
    public WriterRunnable getWriteThead() {
        return writer;
    }

    /**
     * start the write thread of the engine and this is actually called by the first pv when creating channel
     * @param configservice  configservice used by this writer
     */
    public void startWriteThread(ConfigService configservice) {
        int defaultWritePeriod = PVTypeInfo.getSecondsToBuffer(configservice);
        double actualWrite_period = writer.setWritingPeriod(defaultWritePeriod);
        this.write_period = actualWrite_period;
        if (scheduler == null) {
            scheduler = (ScheduledThreadPoolExecutor) Executors.newScheduledThreadPool(1);
        }
        scheduler.scheduleAtFixedRate(writer, 0, (long) (this.write_period * 1000), TimeUnit.MILLISECONDS);
        isWriteThreadStarted = true;
    }
    /**
     *
     * @return the writing period in second
     */
    public double getWritePeriod() {
        return write_period;
    }
    /**
     *
     * @return the status of the writing thread. return true, if it is started.Otherwise, return false;
     */
    public boolean isWriteThreadStarted() {

        return isWriteThreadStarted;
    }

    @Subscribe
    public void computeMetaInfo(PubSubEvent pubSubEvent) {
        if (pubSubEvent.getDestination().equals("ALL")
                || (pubSubEvent.getDestination().startsWith(myIdentity)
                        && pubSubEvent.getDestination().endsWith(WAR_FILE.ENGINE.toString()))) {
            switch (pubSubEvent.getType()) {
                case "ComputeMetaInfo" -> {
                    String pvName = pubSubEvent.getPvName();
                    try {
                        logger.debug("ComputeMetaInfo called for " + pvName);
                        String fieldName = PVNames.getFieldName(pvName);
                        String[] extraFields = configService.getExtraFields();
                        if (fieldName != null && !fieldName.isEmpty()) {
                            logger.debug("We are not asking for extra fields for a field value " + fieldName
                                    + " for pv " + pvName);
                            extraFields = new String[0];
                        }
                        UserSpecifiedSamplingParams userSpec = new UserSpecifiedSamplingParams();
                        JSONObject jsonObj = (JSONObject) JSONValue.parse(pubSubEvent.getEventData());
                        JSONDecoder<UserSpecifiedSamplingParams> decoder =
                                JSONDecoder.getDecoder(UserSpecifiedSamplingParams.class);
                        decoder.decode(jsonObj, userSpec);

                        ArchiveEngine.getArchiveInfo(
                                pvName,
                                configService,
                                extraFields,
                                userSpec.isUsePVAccess(),
                                new ArchivePVMetaCompletedListener(pvName, lifecycle, myIdentity));
                        PubSubEvent confirmationEvent = new PubSubEvent(
                                "MetaInfoRequested", pubSubEvent.getSource() + "_" + WAR_FILE.MGMT, pvName);
                        lifecycle.getEventBus().post(confirmationEvent);
                    } catch (Exception ex) {
                        logger.error("Exception requesting metainfo for pv " + pvName, ex);
                    }
                }
                case "StartArchivingPV" -> {
                    String pvName = pubSubEvent.getPvName();
                    try {
                        this.startArchivingPV(pvName);
                        PubSubEvent confirmationEvent = new PubSubEvent(
                                "StartedArchivingPV", pubSubEvent.getSource() + "_" + WAR_FILE.MGMT, pvName);
                        lifecycle.getEventBus().post(confirmationEvent);
                    } catch (Exception ex) {
                        logger.error("Exception beginnning archiving pv " + pvName, ex);
                    }
                }
                case "AbortComputeMetaInfo" -> {
                    String pvName = pubSubEvent.getPvName();
                    try {
                        logger.warn("AbortComputeMetaInfo called for " + pvName);
                        this.abortComputeMetaInfo(pvName);
                        // PubSubEvent confirmationEvent = new PubSubEvent("MetaInfoAborted", pubSubEvent.getSource() +
                        // "_"
                        // + WAR_FILE.MGMT, pvName);
                        // lifecycle.getEventBus().post(confirmationEvent);
                    } catch (Exception ex) {
                        logger.error("Exception aborting metainfo for PV " + pvName, ex);
                    }
                }
            }
        } else {
            logger.debug("Skipping processing event meant for " + pubSubEvent.getDestination());
        }
    }

    private static void handlePauseDeleteTypeInfoEvent(
            String pvName, ConfigService configService, PVTypeInfoEvent.ChangeType changeType) {
        try {
            logger.debug("Stopping CA/PVA channels for {} based on {}", pvName, changeType);
            ArchiveEngine.pauseArchivingPV(pvName, configService);
        } catch (Exception ex) {
            logger.error("Exception pausing PV {}", pvName, ex);
        }
    }

    private static void handleResumeTypeInfoEvent(String pvName, ConfigService configService) {
        try {
            logger.debug("Resuming CA/PVA channels for {} based on PVTypeInfo change", pvName);
            ArchiveEngine.resumeArchivingPV(pvName, configService);
        } catch (Exception ex) {
            logger.error("Exception resuming PV {}", pvName, ex);
        }
    }

    @Subscribe
    public void pvTypeInfoChanged(PVTypeInfoEvent event) {
        String pvName = event.pvName();
        if (event.changeType() == ChangeType.TYPEINFO_DELETED) {
            handlePauseDeleteTypeInfoEvent(pvName, configService, event.changeType());
            return;
        }

        PVTypeInfo typeInfo = configService.getTypeInfoForPV(pvName);
        if (typeInfo == null) {
            logger.error("Received PVTypeInfo change without type information for {}", pvName);
            return;
        }
        logger.debug(
                "Received PVTypeInfo changed event for {} ChangeType: {} Paused: {} Appliance: {}",
                pvName,
                event.changeType(),
                typeInfo.isPaused(),
                typeInfo.getApplianceIdentity());
        boolean isPaused = typeInfo.isPaused();
        boolean isConfigIdentity = typeInfo.getApplianceIdentity()
                .equals(lifecycle.getMyApplianceInfo().getIdentity());
        if (isPaused || !isConfigIdentity) {
            handlePauseDeleteTypeInfoEvent(pvName, configService, event.changeType());
        } else if (isConfigIdentity) {
            handleResumeTypeInfoEvent(pvName, configService);
        }
    }

    /**
     * @param newDisconnectCheckTimeoutSeconds
     * This is to be used only for unit testing purposes...
     * There are no guarantees that using this on a running server will be benign.
     */
    public void setDisconnectCheckTimeoutInSecondsForTestingPurposesOnly(int newDisconnectCheckTimeoutSeconds) {
        logger.error(
                "Changing the disconnect timer to {} seconds - this should be done only in the unit tests.",
                newDisconnectCheckTimeoutSeconds);
        disconnectFuture.cancel(false);
        this.disconnectCheckTimeoutInSeconds = newDisconnectCheckTimeoutSeconds;
        this.disconnectCheckerPeriodInSeconds = newDisconnectCheckTimeoutSeconds;
        if (this.miscTasksScheduler != null) {
            logger.info("Shutting down the engine scheduler for misc tasks.");
            miscTasksScheduler.shutdown();
            this.miscTasksScheduler = null;
        }
        this.startMiscTasksScheduler(configService);
    }

    static class ArchivePVMetaCompletedListener implements MetaCompletedListener {
        String pvName;
        private final ApplianceLifecycle lifecycle;
        String myIdentity;

        ArchivePVMetaCompletedListener(String pvName, ApplianceLifecycle lifecycle, String myIdentity) {
            this.pvName = pvName;
            this.lifecycle = lifecycle;
            this.myIdentity = myIdentity;
        }

        @Override
        public void completed(MetaInfo metaInfo) {
            try {
                logger.debug("Completed computing archive info for pv " + pvName);
                PubSubEvent confirmationEvent =
                        new PubSubEvent("MetaInfoFinished", myIdentity + "_" + WAR_FILE.MGMT, pvName);
                JSONEncoder<MetaInfo> encoder = JSONEncoder.getEncoder(MetaInfo.class);
                JSONObject metaInfoObj = encoder.encode(metaInfo);
                confirmationEvent.setEventData(JSONValue.toJSONString(metaInfoObj));
                lifecycle.getEventBus().post(confirmationEvent);
            } catch (Exception ex) {
                logger.error("Exception sending across metainfo for pv " + pvName, ex);
            }
        }
    }

    private void startArchivingPV(String pvName) throws Exception {
        PVTypeInfo typeInfo = configService.getTypeInfoForPV(pvName);
        if (typeInfo == null) {
            logger.error(
                    "Unable to find pvTypeInfo for PV" + pvName
                            + ". This is an error; this method should be called after the pvTypeInfo has been determined and settled in the DHT");
            throw new IOException("Unable to find pvTypeInfo for PV" + pvName);
        }

        ArchDBRTypes dbrType = typeInfo.getDBRType();
        // The first data store in the policy is always the first destination; hence thePolicy.getDataStores()[0]
        StoragePlugin firstDest = StoragePluginURLParser.parseStoragePlugin(typeInfo.getDataStores()[0], configService);
        SamplingMethod samplingMethod = typeInfo.getSamplingMethod();
        float samplingPeriod = typeInfo.getSamplingPeriod();

        Instant lastKnownTimeStamp = typeInfo.determineLastKnownEventFromStores(configService);
        String controllingPV = typeInfo.getControllingPV();
        String[] archiveFields = typeInfo.getArchiveFields();

        logger.info("Archiving PV " + pvName + "using " + samplingMethod.toString() + " with a sampling period of "
                + samplingPeriod + "(s)");
        ArchiveEngine.archivePV(
                pvName,
                samplingPeriod,
                samplingMethod,
                firstDest,
                configService,
                dbrType,
                lastKnownTimeStamp,
                controllingPV,
                archiveFields,
                typeInfo.getHostName(),
                typeInfo.isUsePVAccess(),
                typeInfo.isUseDBEProperties());
    }

    public boolean abortComputeMetaInfo(String pvName) {
        return MetaGet.abortMetaGet(pvName);
    }

    /**
     * A class that loops thru the archive channels and checks for connectivity.
     * We start connecting up the metachannels only after a certain percentage of channels have connected up.
     * @author mshankar
     *
     */
    private final class DisconnectChecker implements Runnable {
        private final ConfigService configService;

        private DisconnectChecker(ConfigService configService) {
            this.configService = configService;
        }

        @Override
        public void run() {
            try {
                // We run thru all the channels
                // - if a channel has not reconnected in disconnectCheckTimeoutInMinutes,
                // we pause and resume the channel. (No longer done)
                if (lifecycle.isShuttingDown()) {
                    logger.debug("Skipping checking for disconnected channels as the system is shutting down.");
                    return;
                }
                logger.info("Checking for disconnected channels.");
                LinkedList<String> disconnectedPVNames = new LinkedList<String>();
                LinkedList<String> needToStartMetaChannelPVNames = new LinkedList<String>();
                int totalChannels = EngineContext.this.channelList.size();
                long disconnectTimeoutInSeconds = EngineContext.this.disconnectCheckTimeoutInSeconds;
                for (ArchiveChannel channel : EngineContext.this.channelList.values()) {
                    checkChannelDisconnectTime(
                            disconnectedPVNames, needToStartMetaChannelPVNames, disconnectTimeoutInSeconds, channel);
                }

                int disconnectedChannelCount = disconnectedPVNames.size();

                logger.info(
                        "Disconnected channels {} channels needing to start meta channels {} out of a total of {}",
                        disconnectedChannelCount,
                        needToStartMetaChannelPVNames.size(),
                        totalChannels);

                // Need to start up the metachannels here after we determine that the cluster has started up..
                // To do this we update the connected/disconnected count for this appliance.
                // We fire up the metachannels gradually only after the entire cluster's connected PV count has reached
                // a certain threshold.
                // First we see if the percentage of disconnected channels in this appliance is lower than a threshold
                if (!needToStartMetaChannelPVNames.isEmpty()) {
                    if ((disconnectedChannelCount * 100.0) / totalChannels
                            < MAXIMUM_DISCONNECTED_CHANNEL_PERCENTAGE_BEFORE_STARTING_METACHANNELS) {
                        boolean kickOffMetaChannels = true;
                        // Then we repeat the same check for the other appliances in this cluster
                        for (ApplianceInfo applianceInfo : configService.getAppliancesInCluster()) {
                            if (applianceInfo.getIdentity().equals(myIdentity)) {
                                // We do not check for ourself...
                            } else {
                                String connectedPVCountURL =
                                        applianceInfo.getEngineURL() + "/getConnectedPVCountForAppliance";
                                try {
                                    JSONObject connectedPVCount =
                                            GetUrlContent.getURLContentAsJSONObject(connectedPVCountURL);
                                    int applianceTotalPVCount =
                                            Integer.parseInt((String) connectedPVCount.get("total"));
                                    // This really needs to be based on some cluster-wide event where all the appliances
                                    // have had their chance at connecting to their PVs.
                                    // All of these approaches are only approximations
                                    if (applianceTotalPVCount <= 0) continue;
                                    int applianceDisconnectedPVCount =
                                            Integer.parseInt((String) connectedPVCount.get("disconnected"));
                                    if ((applianceDisconnectedPVCount * 100.0 / applianceTotalPVCount)
                                            < MAXIMUM_DISCONNECTED_CHANNEL_PERCENTAGE_BEFORE_STARTING_METACHANNELS) {
                                        logger.debug("Appliance " + applianceInfo.getIdentity()
                                                + " has connected to most of its channels");
                                    } else {
                                        if (configService.hasClusterFinishedInitialization()
                                                && applianceTotalPVCount != 0) {
                                            logger.info(
                                                    "Appliance " + applianceInfo.getIdentity()
                                                            + " has not connected to most of its channels. Skipping starting of meta channels");
                                            kickOffMetaChannels = false;
                                        }
                                        break;
                                    }
                                } catch (Throwable t) {
                                    logger.error(
                                            "Exception checking for disconnected PVs on appliance "
                                                    + applianceInfo.getIdentity() + " using URL " + connectedPVCountURL,
                                            t);
                                }
                            }
                        }

                        if (kickOffMetaChannels) {
                            logger.info("Kicking off metachannel connections");
                            // We can kick off the metachannels. We kick them off a few at a time.
                            for (int i = 0; i < METACHANNELS_TO_START_AT_A_TIME; i++) {
                                String channelPVNameToKickOffMetaFields = needToStartMetaChannelPVNames.poll();
                                if (channelPVNameToKickOffMetaFields != null) {
                                    logger.debug("Starting meta channels for " + channelPVNameToKickOffMetaFields);
                                    ArchiveChannel channelToKickOffMetaFields =
                                            EngineContext.this.channelList.get(channelPVNameToKickOffMetaFields);
                                    channelToKickOffMetaFields.startUpMetaChannels();
                                } else {
                                    logger.debug("No more metachannels to start");
                                    break;
                                }
                            }
                        }
                    }
                }
            } catch (Throwable t) {
                logger.error("Exception doing the pause/resume checks", t);
            }
        }

        private boolean checkChannelDisconnectTime(
                LinkedList<String> disconnectedPVNames,
                LinkedList<String> needToStartMetaChannelPVNames,
                long disconnectTimeoutInSeconds,
                ArchiveChannel channel) {
            if (!channel.isConnected()) {
                logger.debug(
                        "{} is not connected since {}. "
                                + "See if we have requested for it greater than {} and have still not connected.",
                        channel.getName(),
                        channel.getSecondsElapsedSinceSearchRequest(),
                        disconnectTimeoutInSeconds);
                if (disconnectTimeoutInSeconds > 0
                        && channel.getSecondsElapsedSinceSearchRequest() > disconnectTimeoutInSeconds) {
                    disconnectedPVNames.add(channel.getName());
                } else {
                    if (disconnectTimeoutInSeconds > 0) {
                        logger.debug(channel.getName()
                                + " is not connected but we still have some time to go before attempting pause/resume "
                                + channel.getSecondsElapsedSinceSearchRequest()
                                + " and disconnectTimeoutInSeconds " + disconnectTimeoutInSeconds);
                    } else {
                        return true;
                    }
                }
            } else {
                // Channel is connected.
                logger.debug(channel.getName()
                        + " is connected. Seeing if we need to start up the meta channels for the fields.");
                if (channel.metaChannelsNeedStartingUp()) {
                    needToStartMetaChannelPVNames.add(channel.getName());
                }
            }
            return false;
        }
    }

    /**
     * Go thru all the contexts and return channels whose names match this
     * This is to be used for for testing purposes only.
     * This may not work in running servers; so, please avoid use outside unit tests.
     */
    public static class CommandThreadChannel {
        JCACommandThread commandThread;
        Channel channel;

        public CommandThreadChannel(JCACommandThread commandThread, Channel channel) {
            this.commandThread = commandThread;
            this.channel = channel;
        }

        public JCACommandThread getCommandThread() {
            return commandThread;
        }

        public Channel getChannel() {
            return channel;
        }
    }

    public List<CommandThreadChannel> getAllChannelsForPV(String pvName) {
        LinkedList<CommandThreadChannel> retval = new LinkedList<CommandThreadChannel>();
        String pvNameOnly = pvName.split("\\.")[0];
        for (JCACommandThread command_thread : this.command_threads) {
            for (Channel channel : command_thread.getAllChannelsForPV(pvNameOnly)) {
                retval.add(new CommandThreadChannel(command_thread, channel));
            }
        }
        return retval;
    }

    /**
     * Per FRIB/PSI, we have a configuration knob to increase/decrease the sample buffer size used by the engine for all PV's.
     * This comes from archappl.properties and is a double - by default 1.0 which means we leave the buffer size computation as is.
     * If you want to increase buffer size globally to 150% of what is normally computed, set this to 1.5
     * @return sampleBufferCapacityAdjustment  &emsp;
     */
    public double getSampleBufferCapacityAdjustment() {
        return sampleBufferCapacityAdjustment;
    }

    /**
     * Use EPICS_V3_PV's updateTotalMetaInfo to update the metadata once every 24 hours.
     * @author mshankar
     *
     */
    private class MetadataUpdater implements Runnable {
        public void run() {
            logger.info("Starting the daily update of metadata information");
            int pvCount = 0;
            for (ArchiveChannel channel : EngineContext.this.channelList.values()) {
                if (channel.isConnected()) {
                    logger.debug("Updating metadata for " + channel.getName());
                    channel.updateMetadataOnceADay(EngineContext.this);
                    pvCount++;
                    // 100,000 PVs should complete in 100,000/(100*(1000/250)) seconds approx 5 minutes
                    if (pvCount % 100 == 0) {
                        try {
                            Thread.sleep(250);
                        } catch (Throwable t) {
                        }
                    }
                }
            }
            logger.info("Completed scheduling the daily update of metadata information");
        }
    }

    /**
     * Get the total channel count as CAJ sees it.
     * @return totalCAJChannelCount  &emsp;
     */
    public int getCAJChannelCount() {
        int totalCAJChannelCount = 0;
        for (JCACommandThread commandThread : command_threads) {
            totalCAJChannelCount += commandThread.getTotalChannelCount();
        }
        return totalCAJChannelCount;
    }

    private void iniV4ChannelProvidert() {
        if (pvaClient == null) {
            logger.info("Creating shared PVA client for engine context");
            try {
                pvaClient = new PVAClient();
                logger.info("Created shared PVA client {}", System.identityHashCode(pvaClient));
            } catch (Exception e) {
                logger.error("Exception when initializing PVA Client", e);
            }
        }
    }

    public PVAClient getPVAClient() {
        return pvaClient;
    }

    public ScheduledThreadPoolExecutor getMiscTasksScheduler() {
        return miscTasksScheduler;
    }

    /**
     * Get the number of tasks pending in the main scheduler.
     * This is the one that powers the write thread.
     * @return
     */
    public int getMainSchedulerPendingTasks() {
        if (scheduler != null) {
            return scheduler.getQueue().size();
        } else {
            return -1;
        }
    }

    /**
     * Return some details on the CAJ contexts for the metrics page.
     * @return
     */
    public List<Map<String, String>> getCAJContextDetails() {
        List<Map<String, String>> ret = new LinkedList<Map<String, String>>();

        int channelsWithPendingSearchRequests = 0;
        int totalChannels = 0;

        for (JCACommandThread commandThread : this.command_threads) {
            totalChannels += commandThread.getTotalChannelCount();
            channelsWithPendingSearchRequests += commandThread.getChannelsWithPendingSearchRequests();
        }

        Map<String, String> obj = new LinkedHashMap<String, String>();
        obj.put("name", "Channels with pending search requests");
        obj.put("value", channelsWithPendingSearchRequests + " of " + totalChannels);
        obj.put("source", "engine");
        ret.add(obj);
        return ret;
    }

    static class PVCounts implements EAABulkOperation<CachedPVCounts> {
        @Override
        public CachedPVCounts call(ConfigService configService) {
            return configService.getCachedPVCountsForThisAppliance();
        }
    }

    public int getPausedPVCount() {
        Map<String, CachedPVCounts> pvCountsByAppliance = configService.executeClusterWide(new PVCounts());
        return pvCountsByAppliance
                .getOrDefault(
                        configService
                                .getApplianceLifecycle()
                                .getMyApplianceInfo()
                                .getIdentity(),
                        new CachedPVCounts(0, 0))
                .pausedPVCount();
    }

    public List<Map<String, String>> getCommandThreadDetails() {
        List<Map<String, String>> ret = new LinkedList<Map<String, String>>();
        for (JCACommandThread th : this.command_threads) {
            ret.addAll(th.getCommandThreadDetails());
        }
        return ret;
    }

    @Override
    public String toString() {
        return "EngineContext{" + "writer="
                + writer + ", isWriteThreadStarted="
                + isWriteThreadStarted + ", scheduler="
                + scheduler + ", write_period="
                + write_period + ", channelList="
                + channelList + ", command_threads="
                + Arrays.toString(command_threads) + ", pvaClient="
                + pvaClient + ", totalTimeConsumedByWriter="
                + totalTimeConsumedByWriter + ", totalChannelIOTimeConsumedByWriter="
                + totalChannelIOTimeConsumedByWriter + ", totalChannelsWritten="
                + totalChannelsWritten + ", countOfWrittingByWriter="
                + countOfWrittingByWriter + ", skippedWriteCycles="
                + skippedWriteCycles + ", controlingPVList="
                + controlingPVList + ", configService="
                + configService + ", myIdentity='"
                + myIdentity + '\'' + ", scanScheduler="
                + scanScheduler + ", miscTasksScheduler="
                + miscTasksScheduler + ", disconnectCheckTimeoutInSeconds="
                + disconnectCheckTimeoutInSeconds + ", disconnectCheckerPeriodInSeconds="
                + disconnectCheckerPeriodInSeconds + ", disconnectFuture="
                + disconnectFuture + ", sampleBufferCapacityAdjustment="
                + sampleBufferCapacityAdjustment + ", writeThreadCount="
                + writeThreadCount + '}';
    }
}
