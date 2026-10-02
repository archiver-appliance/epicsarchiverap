package edu.stanford.slac.archiverappliance.plain.pb;

import edu.stanford.slac.archiverappliance.plain.AppendDataStateData;
import edu.stanford.slac.archiverappliance.plain.EventFileWriter;
import edu.stanford.slac.archiverappliance.plain.FileInfo;
import edu.stanford.slac.archiverappliance.plain.PlainFileHandler;
import edu.stanford.slac.archiverappliance.plain.URLKey;
import org.epics.archiverappliance.Event;
import org.epics.archiverappliance.EventStream;
import org.epics.archiverappliance.common.BasicContext;
import org.epics.archiverappliance.common.BiDirectionalIterable;
import org.epics.archiverappliance.common.PartitionGranularity;
import org.epics.archiverappliance.config.ArchDBRTypes;
import org.epics.archiverappliance.config.PVNameToKeyMapping;
import org.epics.archiverappliance.data.DBRTimeEvent;
import org.epics.archiverappliance.data.FieldValues;
import org.epics.archiverappliance.data.HashMapEvent;
import org.epics.archiverappliance.engine.model.ArchiveChannel;
import org.epics.archiverappliance.etl.ETLDest;
import org.epics.archiverappliance.etl.common.DefaultETLInfoListProcessor;
import org.epics.archiverappliance.etl.common.ETLInfoListProcessor;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

public class PBPlainFileHandler implements PlainFileHandler {

    public static final String PB_PLUGIN_IDENTIFIER = "pb";
    public static final String pbFileExtension = ".pb";
    public static int SIZE_THAT_DETERMINES_A_SMALL_FILE = 4 * 1024;

    @Override
    public String pluginIdentifier() {
        return PB_PLUGIN_IDENTIFIER;
    }

    @Override
    public void initCompression(Map<String, String> queryStrings) {
        // Compression for PB files is supported by specifying a NIO2 URI as the rootFolder.
    }

    @Override
    public FileInfo fileInfo(Path path) throws IOException {
        return new PBFileInfo(path);
    }

    @Override
    public String toString() {
        return ("PBPlainFileHandler");
    }

    @Override
    public EventStream getTimeStream(
            String pvName, Path path, ArchDBRTypes dbrType, Instant start, Instant end, boolean skipSearch)
            throws IOException {
        return new FileBackedPBEventStream(pvName, path, dbrType, start, end, skipSearch);
    }

    @Override
    public EventStream getTimeStream(
            String pvName, Path path, Instant start, Instant end, boolean skipSearch, FileInfo fileInfo)
            throws IOException {
        return new FileBackedPBEventStream(pvName, path, fileInfo.getType(), start, end, skipSearch);
    }

    @Override
    public EventStream getStream(String pvName, Path path, ArchDBRTypes dbrType) throws IOException {
        return new FileBackedPBEventStream(pvName, path, dbrType);
    }

    @Override
    public AppendDataStateData appendDataStateData(
            Instant timestamp,
            PartitionGranularity partitionGranularity,
            String rootFolder,
            String desc,
            PVNameToKeyMapping pv2key) {
        return new PBAppendDataStateData(partitionGranularity, rootFolder, desc, timestamp, pv2key, getPathResolver());
    }

    @Override
    public EventFileWriter createEventFileWriter(String pvName, Path path, ArchDBRTypes type, short year)
            throws IOException {
        return new PBEventFileWriter(pvName, path, type, year);
    }

    @Override
    public void markForDeletion(Path path) {
        // Nothing for PB files
    }

    @Override
    public void dataMovePaths(
            BasicContext context,
            String pvName,
            String randSuffix,
            String suffix,
            String rootFolder,
            PVNameToKeyMapping pv2key)
            throws IOException {
        PlainFileHandler.movePaths(context, pvName, randSuffix, suffix, rootFolder, getPathResolver(), pv2key);
    }

    @Override
    public void dataDeleteTempFiles(
            BasicContext context, String pvName, String randSuffix, String rootFolder, PVNameToKeyMapping pv2key)
            throws IOException {
        PlainFileHandler.deleteTempFiles(context, pvName, randSuffix, rootFolder, getPathResolver(), pv2key);
    }

    @Override
    public ETLInfoListProcessor optimisedETLInfoListProcessor(ETLDest etlDest) {
        return new DefaultETLInfoListProcessor(etlDest);
    }

    public Event findByTime(
            List<Path> pathList,
            String pvName,
            Instant atTime,
            Instant startAtTime,
            BiDirectionalIterable.IterationDirection direction)
            throws IOException {
        for (Path path : pathList) {
            logger.info("Iterating thru {}", path);
            FileInfo fileInfo = fileInfo(path);
            try (EventStream strm = getStreamForIteration(pvName, path, startAtTime, fileInfo.getType(), direction)) {
                HashMapEvent resultEvent = findByTimeInStream(strm, atTime, direction);
                if (resultEvent != null) {
                    List<Path> metadataPaths;
                    if (direction == BiDirectionalIterable.IterationDirection.BACKWARDS) {
                        metadataPaths = pathList.subList(pathList.indexOf(path), pathList.size());
                    } else {
                        metadataPaths = new ArrayList<>(pathList.subList(0, pathList.indexOf(path) + 1));
                        Collections.reverse(metadataPaths);
                    }
                    return addFieldValuesFromFiles(pvName, metadataPaths, fileInfo.getType(), resultEvent);
                }
            }
        }
        return null;
    }

    public static EventStream getStreamForIteration(
            String pvName,
            Path path,
            Instant startAtTime,
            ArchDBRTypes archDBRTypes,
            BiDirectionalIterable.IterationDirection direction)
            throws IOException {
        if (Files.size(path) < SIZE_THAT_DETERMINES_A_SMALL_FILE) {
            return new ArrayListEventStreamWithPositionedIterator(pvName, path, startAtTime, archDBRTypes, direction);
        }

        return new FileBackedPBEventStream(pvName, path, archDBRTypes, startAtTime, direction);
    }

    private static boolean foundEvent(
            Instant eventTime, Instant atTime, BiDirectionalIterable.IterationDirection direction) {
        return ((direction == BiDirectionalIterable.IterationDirection.BACKWARDS && eventTime.isBefore(atTime))
                || (direction == BiDirectionalIterable.IterationDirection.FORWARDS && eventTime.isAfter(atTime))
                || eventTime.equals(atTime));
    }

    /**
     * Find the first event close to atTime in the stream, for the direction given.
     *
     * @param strm Stream of events
     * @param atTime Time to look for
     * @param direction Direction to look in
     * @return Event close to atTime
     * @throws IOException From reading the stream
     */
    private static HashMapEvent findByTimeInStream(
            EventStream strm, Instant atTime, BiDirectionalIterable.IterationDirection direction) throws IOException {
        for (Event event : strm) {
            if (foundEvent(event.getEventTimeStamp(), atTime, direction)
                    && event instanceof DBRTimeEvent dbrTimeEvent) {
                return new HashMapEvent(strm.getDescription().getArchDBRType(), dbrTimeEvent);
            }
        }
        return null;
    }

    private static Event addFieldValuesFromFiles(
            String pvName, List<Path> paths, ArchDBRTypes dbrType, HashMapEvent resultEvent) throws IOException {
        Instant eventTime = resultEvent.getEventTimeStamp();
        Instant lowerBound = eventTime.minus(ArchiveChannel.SAVE_META_DATA_PERIOD_SECS, ChronoUnit.SECONDS);
        for (Path path : paths) {
            try (EventStream strm = getStreamForIteration(
                    pvName, path, eventTime, dbrType, BiDirectionalIterable.IterationDirection.BACKWARDS)) {
                for (Event event : strm) {
                    if (event.getEventTimeStamp().isBefore(lowerBound)) {
                        return resultEvent;
                    }
                    if (event instanceof FieldValues fv && fv.hasFieldValues()) {
                        copyNotSetFieldValues(fv, resultEvent);
                    }
                }
            }
        }
        return resultEvent;
    }

    private static void copyNotSetFieldValues(FieldValues fv, HashMapEvent resultEvent) {
        var evFields = fv.getFields();
        if (evFields != null && !evFields.isEmpty()) {
            for (Map.Entry<String, String> fieldValue : evFields.entrySet()) {
                String fieldValueValue = resultEvent.getFieldValue(fieldValue.getKey());
                if (fieldValueValue == null) {
                    resultEvent.addFieldValue(fieldValue.getKey(), fieldValue.getValue());
                }
            }
        }
    }

    @Override
    public Event dataAtTime(
            List<Path> pathList,
            String pvName,
            Instant atTime,
            Instant startAtTime,
            BiDirectionalIterable.IterationDirection direction)
            throws IOException {
        return findByTime(pathList, pvName, atTime, startAtTime, direction);
    }

    @Override
    public String updateRootFolderStr(String rootFolderStr) {
        return rootFolderStr;
    }

    @Override
    public boolean backUpFiles(boolean backupFilesBeforeETL) {
        return backupFilesBeforeETL;
    }

    @Override
    public Map<URLKey, String> urlOptions() {
        return Map.of();
    }

    @Override
    public String getPathKey(Path path) {
        return path.toAbsolutePath().toString();
    }
}
