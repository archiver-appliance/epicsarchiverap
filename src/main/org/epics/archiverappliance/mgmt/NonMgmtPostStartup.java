package org.epics.archiverappliance.mgmt;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.epics.archiverappliance.config.ApplianceInfo;
import org.epics.archiverappliance.config.ApplianceLifecycle;
import org.epics.archiverappliance.utils.ui.GetUrlContent;

import java.util.concurrent.ScheduledFuture;

/**
 * This pings the mgmt web app to let it know that we have started up.
 * @author mshankar
 *
 */
public class NonMgmtPostStartup implements Runnable {
    private static Logger logger = LogManager.getLogger(NonMgmtPostStartup.class.getName());
    private ScheduledFuture<?> cancellingFuture;
    private final ApplianceLifecycle lifecycle;

    public NonMgmtPostStartup(ApplianceLifecycle lifecycle) {
        this.lifecycle = lifecycle;
    }

    @Override
    public void run() {
        ApplianceInfo myApplianceInfo = lifecycle.getMyApplianceInfo();
        var warFile = lifecycle.getWarFile();
        logger.info("Starting NonMgmtPostStartup for " + warFile + " on appliance " + myApplianceInfo.getIdentity());
        if (lifecycle.isStartupComplete()) {
            cancellingFuture.cancel(false);
            logger.info("Startup complete for webappp " + warFile);
        } else {
            String mgmtPingURL = myApplianceInfo.getMgmtURL() + "/webAppReady?webapp=" + warFile;
            logger.info("Pinging the management webapp using " + mgmtPingURL);
            GetUrlContent.checkURL(mgmtPingURL);
        }
    }

    public void setCancellingFuture(ScheduledFuture<?> cancellingFuture) {
        this.cancellingFuture = cancellingFuture;
    }
}
