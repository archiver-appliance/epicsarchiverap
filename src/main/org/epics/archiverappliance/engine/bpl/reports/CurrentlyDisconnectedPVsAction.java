package org.epics.archiverappliance.engine.bpl.reports;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.epics.archiverappliance.common.BPLAction;
import org.epics.archiverappliance.common.TimeUtils;
import org.epics.archiverappliance.config.ConfigService;
import org.epics.archiverappliance.engine.model.ArchiveChannel;
import org.epics.archiverappliance.engine.pv.PVMetrics;
import org.epics.archiverappliance.utils.ui.MimeTypeConstants;
import org.json.simple.JSONValue;

import java.io.IOException;
import java.io.PrintWriter;
import java.util.HashMap;
import java.util.LinkedList;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

public class CurrentlyDisconnectedPVsAction implements BPLAction {
    private static Logger logger = LogManager.getLogger(CurrentlyDisconnectedPVsAction.class.getName());

    @Override
    public void execute(HttpServletRequest req, HttpServletResponse resp, ConfigService configService)
            throws IOException {
        String limit = req.getParameter("limit");
        boolean hasLimit = limit != null;
        int limitInt = limit != null ? Integer.parseInt(limit) : -1;
        String identity =
                configService.getApplianceLifecycle().getMyApplianceInfo().getIdentity();
        logger.info("Currently disconnected PVs for appliance "
                + configService.getApplianceLifecycle().getMyApplianceInfo().getIdentity());
        resp.setContentType(MimeTypeConstants.APPLICATION_JSON);
        LinkedList<HashMap<String, String>> result = new LinkedList<HashMap<String, String>>();
        try (PrintWriter out = resp.getWriter()) {
            int count = 0;
            for (ArchiveChannel channel :
                    configService.getEngineContext().getChannelList().values()) {
                PVMetrics pvMetrics = channel.getPVMetrics();
                if (!pvMetrics.isConnected()) {
                    String pvName = pvMetrics.getPvName();
                    if (channel.isPaused()) {
                        logger.debug("Skipping a paused PV " + pvName);
                        continue;
                    }
                    HashMap<String, String> pvStatus = new HashMap<String, String>();
                    result.add(pvStatus);
                    pvStatus.put("pvName", pvName);
                    pvStatus.put("instance", identity);
                    pvStatus.put(
                            "lastKnownEvent",
                            TimeUtils.convertToHumanReadableString(pvMetrics.getSecondsOfLastEvent()));
                    long connectionLastLostEpochSeconds = pvMetrics.getConnectionLastLostEpochSeconds();
                    pvStatus.put(
                            "connectionLostAt",
                            connectionLastLostEpochSeconds > 0
                                    ? TimeUtils.convertToHumanReadableString(connectionLastLostEpochSeconds)
                                    : TimeUtils.convertToHumanReadableString(configService
                                            .getApplianceLifecycle()
                                            .getTimeOfAppserverStartup()));
                    pvStatus.put(
                            "noConnectionAsOfEpochSecs",
                            Long.toString(
                                    connectionLastLostEpochSeconds > 0
                                            ? connectionLastLostEpochSeconds
                                            : configService
                                                    .getApplianceLifecycle()
                                                    .getTimeOfAppserverStartup()));
                    String hostName = channel.getHostName();
                    pvStatus.put("hostName", hostName != null ? hostName : "N/A");
                    pvStatus.put("commandThreadID", Integer.toString(channel.getJCACommandThreadID()));
                }
                count++;
                if (hasLimit && count >= limitInt) {
                    break;
                }
            }
            out.println(JSONValue.toJSONString(result));
        }
    }
}
