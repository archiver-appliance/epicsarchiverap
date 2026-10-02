package org.epics.archiverappliance.engine.pv;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import org.epics.archiverappliance.common.POJOEvent;
import org.epics.archiverappliance.config.ArchDBRTypes;
import org.epics.archiverappliance.config.MetaInfo;
import org.epics.archiverappliance.data.DBRTimeEvent;
import org.epics.archiverappliance.data.ScalarValue;
import org.junit.jupiter.api.Test;

import java.time.Instant;

class EPICS_V3_PVFirstMetadataTest {
    @Test
    void firstWriteIncludesControlFieldsBeforeArchiveFieldMonitorsConnect() {
        EPICS_V3_PV pv = new EPICS_V3_PV("testPV", null, 0);
        pv.markPVHasMetafields(true);
        MetaInfo basicInfo = pv.getTotalMetaInfo();
        basicInfo.setUnit("");
        basicInfo.setUpperAlarmLimit(90.0);
        basicInfo.setLowerAlarmLimit(12.0);

        DBRTimeEvent firstSample = sample();
        pv.aboutToWriteBuffer(firstSample);

        assertEquals("90.0", firstSample.getFieldValue("HIHI"));
        assertEquals("12.0", firstSample.getFieldValue("LOLO"));

        pv.updataMetaFieldValue("testPV.HIHI", "85.0");
        DBRTimeEvent nextSample = sample();
        pv.aboutToWriteBuffer(nextSample);
        assertEquals("85.0", nextSample.getFieldValue("HIHI"));
    }

    @Test
    void firstWriteWithoutControlInfoDoesNotStoreDefaultLimits() {
        EPICS_V3_PV pv = new EPICS_V3_PV("testPV", null, 0);
        pv.markPVHasMetafields(true);
        DBRTimeEvent firstSample = sample();

        pv.aboutToWriteBuffer(firstSample);

        assertFalse(firstSample.hasFieldValues());
    }

    private static DBRTimeEvent sample() {
        return (DBRTimeEvent)
                new POJOEvent(ArchDBRTypes.DBR_SCALAR_DOUBLE, Instant.now(), new ScalarValue<>(1.0), 0, 0).makeClone();
    }
}
