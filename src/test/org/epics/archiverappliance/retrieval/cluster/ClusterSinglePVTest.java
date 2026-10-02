package org.epics.archiverappliance.retrieval.cluster;

import static org.epics.archiverappliance.config.ConfigServiceForTests.DATA_RETRIEVAL_URL;
import static org.epics.archiverappliance.retrieval.TypeInfoUtil.updateTypeInfo;
import static org.epics.archiverappliance.utils.ui.GetUrlContent.getURLContentAsJSONArray;
import static org.epics.archiverappliance.utils.ui.URIUtils.pluginString;

import edu.stanford.slac.archiverappliance.plain.PlainStoragePlugin;
import edu.stanford.slac.archiverappliance.plain.PlainStorageType;
import org.apache.commons.io.FileUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.epics.archiverappliance.Event;
import org.epics.archiverappliance.EventStream;
import org.epics.archiverappliance.TomcatSetup;
import org.epics.archiverappliance.common.BasicContext;
import org.epics.archiverappliance.common.POJOEvent;
import org.epics.archiverappliance.common.TimeUtils;
import org.epics.archiverappliance.common.remotable.ArrayListEventStream;
import org.epics.archiverappliance.common.remotable.RemotableEventStreamDesc;
import org.epics.archiverappliance.config.ArchDBRTypes;
import org.epics.archiverappliance.config.ConfigService;
import org.epics.archiverappliance.config.ConfigServiceForTests;
import org.epics.archiverappliance.data.DBRTimeEvent;
import org.epics.archiverappliance.data.ScalarValue;
import org.epics.archiverappliance.retrieval.workers.CurrentThreadWorkerEventStream;
import org.epics.archiverappliance.utils.simulation.SimulationEventStream;
import org.epics.archiverappliance.utils.simulation.SineGenerator;
import org.json.simple.JSONArray;
import org.json.simple.JSONObject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.File;
import java.io.IOException;
import java.io.UnsupportedEncodingException;
import java.net.URL;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

@Tag("integration")
public class ClusterSinglePVTest {
    private static final Logger logger = LogManager.getLogger(ClusterSinglePVTest.class.getName());
    private final TomcatSetup tomcatSetup = new TomcatSetup();
    private final String ltsFolder = System.getenv("ARCHAPPL_LONG_TERM_FOLDER");
    private final String prefixPvName = ClusterSinglePVTest.class.getSimpleName();
    private final String pvName = prefixPvName + ":dataretrieval";
    private final File ltsPVFolder = new File(ltsFolder + File.separator + prefixPvName);
    short year = TimeUtils.getCurrentYear();

    @BeforeEach
    public void setUp() throws Exception {
        tomcatSetup.setUpClusterWithWebApps(this.getClass().getSimpleName(), 2);

        if (ltsPVFolder.exists()) {
            FileUtils.deleteDirectory(ltsPVFolder);
        }
    }

    @AfterEach
    public void tearDown() throws Exception {
        tomcatSetup.tearDown();
        if (ltsPVFolder.exists()) {
            FileUtils.deleteDirectory(ltsPVFolder);
        }
    }

    /**
     * Test to make sure that data is retrieved from across clusters.
     *
     * @throws Exception
     * @throws UnsupportedEncodingException
     */
    @ParameterizedTest
    @EnumSource(PlainStorageType.class)
    public void singlePvsAcrossCluster(PlainStorageType plainStorageType) throws Exception {
        PlainStoragePlugin pbplugin = new PlainStoragePlugin(plainStorageType);

        ConfigService configService = new ConfigServiceForTests(-1);

        // Set up pbplugin so that data can be retrieved using the instance
        pbplugin.initialize(
                pluginString(
                        plainStorageType,
                        "localhost",
                        "name=LTS&rootFolder=" + ltsFolder + "&partitionGranularity=PARTITION_YEAR"),
                configService);

        short currentYear = TimeUtils.getCurrentYear();
        String startString = currentYear + "-11-17T16:00:00.000Z";
        String endString = currentYear + "-11-17T16:01:00.000Z";

        Instant start = TimeUtils.convertFromISO8601String(startString);
        Instant end = TimeUtils.convertFromISO8601String(endString);

        // Generate an event stream to populate the PB files
        SimulationEventStream simstream =
                new SimulationEventStream(ArchDBRTypes.DBR_SCALAR_DOUBLE, new SineGenerator(0), start, end, 1);
        try (BasicContext context = new BasicContext()) {
            pbplugin.appendData(context, pvName, simstream);
        }
        logger.info("Done generating data for PV in " + ltsPVFolder.getAbsolutePath());

        updateTypeInfo(configService, pbplugin, pvName, "2013-11-11T14:49:58.523Z", "appliance1");

        logger.info("Added " + pvName + " to appliance0");

        try {
            Thread.sleep(5 * 1000);
        } catch (Exception ignored) {
        }

        Instant pluginstart = start;

        Map<String, List<JSONObject>> pvToData = retrieveJsonResults(startString, endString);

        logger.info("Received response from server; now retrieving data using PBStoragePlugin Start: " + start
                + " End: " + end);

        try (BasicContext context = new BasicContext();
                EventStream pv1ResultsStream = new CurrentThreadWorkerEventStream(
                        pvName, pbplugin.getDataForPV(context, pvName, pluginstart, end))) {
            compareDataAndInstants(pvName, pvToData.get(pvName), pv1ResultsStream);
        }
        Map<String, List<JSONObject>> pvToDataNoRedirect = retrieveJsonResults(startString, endString);

        logger.info("Received response from server; now retrieving data using PBStoragePlugin Start: " + start
                + " End: " + end);

        try (BasicContext context = new BasicContext();
                EventStream pv1ResultsStream = new CurrentThreadWorkerEventStream(
                        pvName, pbplugin.getDataForPV(context, pvName, pluginstart, end))) {
            compareDataAndInstants(pvName, pvToDataNoRedirect.get(pvName), pv1ResultsStream);
        }
    }

    @ParameterizedTest
    @EnumSource(PlainStorageType.class)
    public void metadataAtStartAndEndAcrossCluster(PlainStorageType plainStorageType) throws Exception {
        String metadataPV = pvName + ":metadata:" + plainStorageType.name();
        ConfigService configService = new ConfigServiceForTests(-1);
        PlainStoragePlugin plugin = new PlainStoragePlugin(plainStorageType);
        plugin.initialize(
                pluginString(
                        plainStorageType,
                        "localhost",
                        "name=LTS&rootFolder=" + ltsFolder + "&partitionGranularity=PARTITION_YEAR"),
                configService);

        Instant refresh = Instant.parse((year - 1) + "-06-15T00:00:00Z");
        Instant start = refresh.plusSeconds(3600);
        Instant end = refresh.plusSeconds(7200);
        ArrayListEventStream events = new ArrayListEventStream(
                (short) (year - 1),
                new RemotableEventStreamDesc(ArchDBRTypes.DBR_SCALAR_DOUBLE, metadataPV, (short) (year - 1)));
        events.add(metadataEvent(refresh, 1.0, Map.of("HIHI", "initial", "LOLO", "initial", "HIGH", "initial")));
        events.add(metadataEvent(start, 2.0, Map.of("HIHI", "at-start")));
        events.add(metadataEvent(end, 3.0, Map.of("LOLO", "at-end")));
        events.add(metadataEvent(end.plusSeconds(3600), 4.0, Map.of("HIGH", "after-end")));
        try (BasicContext context = new BasicContext()) {
            plugin.appendData(context, metadataPV, events);
        }
        updateTypeInfo(configService, plugin, metadataPV, "2013-11-11T14:49:58.523Z", "appliance1");

        String url = DATA_RETRIEVAL_URL + "/data/getData.json?pv="
                + URLEncoder.encode(metadataPV, StandardCharsets.UTF_8)
                + "&from=" + URLEncoder.encode(start.toString(), StandardCharsets.UTF_8)
                + "&to=" + URLEncoder.encode(end.toString(), StandardCharsets.UTF_8)
                + "&fetchStartMetadata=true&fetchEndMetadata=true";
        JSONArray result = getURLContentAsJSONArray(url, true);
        Assertions.assertNotNull(result);
        Assertions.assertEquals(1, result.size());
        JSONObject response = (JSONObject) result.get(0);
        Assertions.assertEquals(2, ((JSONArray) response.get("data")).size());
        JSONObject meta = (JSONObject) response.get("meta");
        Assertions.assertEquals(metadataPV, meta.get("name"));
        Assertions.assertEquals("at-start", meta.get("start_HIHI"));
        Assertions.assertEquals("initial", meta.get("start_LOLO"));
        Assertions.assertEquals("initial", meta.get("start_HIGH"));
        Assertions.assertEquals("at-start", meta.get("end_HIHI"));
        Assertions.assertEquals("at-end", meta.get("end_LOLO"));
        Assertions.assertEquals("initial", meta.get("end_HIGH"));
    }

    private static DBRTimeEvent metadataEvent(Instant time, double value, Map<String, String> fields) {
        DBRTimeEvent event = (DBRTimeEvent)
                new POJOEvent(ArchDBRTypes.DBR_SCALAR_DOUBLE, time, new ScalarValue<>(value), 0, 0).makeClone();
        event.setFieldValues(new HashMap<>(fields), false);
        return event;
    }

    private Map<String, List<JSONObject>> retrieveJsonResults(String startString, String endString) throws IOException {
        logger.info("Retrieving data using JSON/HTTP and comparing it to retrieval over PBStoragePlugin");

        // Establish a connection with appliance0
        URL obj = new URL(DATA_RETRIEVAL_URL + "/data/getData.json?pv="
                + URLEncoder.encode(pvName, StandardCharsets.UTF_8) + "&from="
                + URLEncoder.encode(startString, StandardCharsets.UTF_8)
                + "&to=" + URLEncoder.encode(endString, StandardCharsets.UTF_8));
        logger.info("Opening this URL: " + obj);
        JSONArray finalResult = getURLContentAsJSONArray(obj.toString(), true);

        // Also hit with metadata flags to ensure integration works without exception
        URL objFirstMeta = new URL(obj + "&fetchStartMetadata=true");
        JSONArray finalResultFirstMeta = getURLContentAsJSONArray(objFirstMeta.toString(), true);
        assert finalResultFirstMeta != null;

        URL objBothMeta = new URL(obj + "&fetchStartMetadata=true&fetchLatestMetadata=true");
        JSONArray finalResultBothMeta = getURLContentAsJSONArray(objBothMeta.toString(), true);
        assert finalResultBothMeta != null;

        URL objEndMeta = new URL(obj + "&fetchEndMetadata=true");
        JSONArray finalResultEndMeta = getURLContentAsJSONArray(objEndMeta.toString(), true);
        assert finalResultEndMeta != null;

        URL objAllMeta = new URL(obj + "&fetchStartMetadata=true&fetchEndMetadata=true&fetchLatestMetadata=true");
        JSONArray finalResultAllMeta = getURLContentAsJSONArray(objAllMeta.toString(), true);
        assert finalResultAllMeta != null;

        Map<String, List<JSONObject>> pvToData = new HashMap<>();
        assert finalResult != null;
        int sizeOfResponse = finalResult.size();

        logger.info("Size of response: " + sizeOfResponse);

        logger.debug("First part: " + finalResult.get(0).toString());

        for (int i = 0; i < sizeOfResponse; i++) {
            logger.debug("Count on the for-loop: " + i);

            // Three explicit castings because Java
            String pvName = ((JSONObject) ((JSONObject) finalResult.get(i)).get("meta"))
                    .get("name")
                    .toString();

            logger.debug("Extracted PV name: " + pvName);

            // Data for PV
            JSONArray pvDataJson = (JSONArray) ((JSONObject) finalResult.get(i)).get("data");
            List<JSONObject> pvData = new ArrayList<>();
            for (Object o : pvDataJson) pvData.add((JSONObject) o);

            pvToData.put(pvName, pvData);

            logger.debug("Grabbed PV " + pvName + " with data " + pvData);
        }

        return pvToData;
    }

    private void compareDataAndInstants(String pvName, List<JSONObject> pvJsonData, EventStream pv1ResultsStream)
            throws NoSuchElementException {
        logger.info("Comparing data for pv " + pvName);
        int counter = 0;
        try {
            for (Event pluginEvent : pv1ResultsStream) {
                JSONObject jsonEvent = pvJsonData.get(counter++);

                // Get values
                double jsonValue = Double.parseDouble(jsonEvent.get("val").toString());
                double pluginValue =
                        Double.parseDouble(pluginEvent.getSampleValue().toString());

                // Get seconds and nanoseconds for JSON
                String jsonSecondsPart = jsonEvent.get("secs").toString();
                String jsonNanosPart = jsonEvent.get("nanos").toString();
                String jsonInstant = jsonSecondsPart + ("000000000" + jsonNanosPart).substring(jsonNanosPart.length());

                // Get seconds and nanoseconds for plugin event
                String pluginSecondsPart = Long.toString(pluginEvent.getEpochSeconds());
                String pluginNanosPart =
                        Integer.toString(pluginEvent.getEventTimeStamp().getNano());
                String pluginInstant =
                        pluginSecondsPart + ("000000000" + pluginNanosPart).substring(pluginNanosPart.length());

                Assertions.assertEquals(
                        jsonInstant,
                        pluginInstant,
                        "JSON timestamp, " + jsonInstant + ", and plugin event timestamp, " + pluginInstant
                                + ", are unequal.");
                Assertions.assertEquals(
                        jsonValue,
                        pluginValue,
                        0.0,
                        "JSON value, " + jsonValue + ", and plugin event value, " + pluginValue + ", are unequal.");
            }
        } catch (IndexOutOfBoundsException e) {
            throw new IndexOutOfBoundsException(
                    "The data obtained from JSON and the plugin class for PV " + pvName + " are unequal in length.");
        }
    }
}
