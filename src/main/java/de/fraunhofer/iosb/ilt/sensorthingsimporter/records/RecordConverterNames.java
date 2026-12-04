/*
 * Copyright (C) 2026 Fraunhofer Institut IOSB, Fraunhoferstr. 1, D 76131
 * Karlsruhe, Germany.
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */
package de.fraunhofer.iosb.ilt.sensorthingsimporter.records;

import static de.fraunhofer.iosb.ilt.sensorthingsimporter.utils.CsvUtils.fillTemplate;

import de.fraunhofer.iosb.ilt.configurable.Utils;
import de.fraunhofer.iosb.ilt.configurable.annotations.ConfigurableField;
import de.fraunhofer.iosb.ilt.configurable.editor.EditorClass;
import de.fraunhofer.iosb.ilt.configurable.editor.EditorList;
import de.fraunhofer.iosb.ilt.configurable.editor.EditorString;
import de.fraunhofer.iosb.ilt.configurable.editor.EditorSubclass;
import de.fraunhofer.iosb.ilt.frostclient.SensorThingsService;
import de.fraunhofer.iosb.ilt.frostclient.model.Entity;
import de.fraunhofer.iosb.ilt.frostclient.model.ModelRegistry;
import de.fraunhofer.iosb.ilt.frostclient.models.SensorThingsV11Sensing;
import de.fraunhofer.iosb.ilt.frostclient.models.SensorThingsV20Core;
import de.fraunhofer.iosb.ilt.frostclient.models.SensorThingsV20Core.ObservationBuilder;
import de.fraunhofer.iosb.ilt.frostclient.models.ext.TimeInstant;
import de.fraunhofer.iosb.ilt.frostclient.models.ext.TimeInterval;
import de.fraunhofer.iosb.ilt.frostclient.models.ext.TimeValue;
import de.fraunhofer.iosb.ilt.frostclient.models.swecommon.AbstractDataComponent;
import de.fraunhofer.iosb.ilt.frostclient.models.swecommon.simple.Quantity;
import de.fraunhofer.iosb.ilt.sensorthingsimporter.ImportException;
import de.fraunhofer.iosb.ilt.sensorthingsimporter.utils.ErrorLog;
import de.fraunhofer.iosb.ilt.sensorthingsimporter.utils.JsonUtils;
import de.fraunhofer.iosb.ilt.sensorthingsimporter.utils.Translator;
import de.fraunhofer.iosb.ilt.sensorthingsimporter.utils.Translator.StringType;
import de.fraunhofer.iosb.ilt.sensorthingsimporter.utils.UnitConverter;
import de.fraunhofer.iosb.ilt.sensorthingsimporter.utils.parsers.Parser;
import de.fraunhofer.iosb.ilt.sensorthingsimporter.utils.parsers.ParserTime;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeParseException;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Collections;
import java.util.List;
import java.util.regex.Pattern;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Converts Tuples, using names to access fields.
 */
public class RecordConverterNames implements RecordConverter {

    private static final Logger LOGGER = LoggerFactory.getLogger(RecordConverterNames.class);
    public static final ZoneId ZONE_Z = ZoneId.of("Z");

    @ConfigurableField(editor = EditorString.class,
            label = "Result", description = "The template to generate the result, can use '{colName|default}' templates.")
    @EditorString.EdOptsString()
    private String colResult;

    @ConfigurableField(editor = EditorString.class, optional = true,
            label = "Missing Value", description = "The value that is a placeholder for 'no value'.")
    @EditorString.EdOptsString(dflt = "")
    private String resultMissing;

    @ConfigurableField(editor = EditorString.class, optional = true,
            label = "Unit", description = "The template to generate the unit of measurement, can use '{colName|default}' templates.")
    @EditorString.EdOptsString()
    private String colUnit;

    @ConfigurableField(editor = EditorClass.class, optional = true,
            label = "UnitConverter", description = "The converter used to convert units.")
    @EditorClass.EdOptsClass(clazz = UnitConverter.class)
    private UnitConverter converter;

    @ConfigurableField(editor = EditorList.class,
            label = "PhenomenonTime", description = "The template(s) to generate the phenomenonTime, can use '{colName|default}' templates.")
    @EditorList.EdOptsList(editor = EditorString.class, minCount = 1, maxCount = 2)
    @EditorString.EdOptsString()
    private List<String> colPhenTime;

    @ConfigurableField(editor = EditorString.class, optional = true,
            label = "ResultTime", description = "The template to generate the resultTime, can use '{colName|default}' templates.")
    @EditorString.EdOptsString()
    private String colResultTime;

    @ConfigurableField(editor = EditorList.class, optional = true,
            label = "ValidTime", description = "The templates to generate the validTime, can use '{colName|default}' templates.")
    @EditorList.EdOptsList(editor = EditorString.class, minCount = 0, maxCount = 2)
    @EditorString.EdOptsString()
    private List<String> colValidTime;

    @ConfigurableField(editor = EditorSubclass.class,
            label = "Datastream", description = "Maps the record to a datastream.")
    @EditorSubclass.EdOptsSubclass(iface = DatastreamMapper.class)
    private DatastreamMapper dsm;

    @ConfigurableField(editor = EditorClass.class, optional = true,
            label = "Time Parser", description = "The parser to use for parsing times.")
    @EditorClass.EdOptsClass(clazz = ParserTime.class)
    private ParserTime timeParser;

    @ConfigurableField(editor = EditorSubclass.class, optional = true,
            label = "Result Parser", description = "The parser to use for parsing results.")
    @EditorSubclass.EdOptsSubclass(iface = Parser.class)
    private Parser resultParser;

    @ConfigurableField(editor = EditorString.class, optional = true,
            label = "parameters Template", description = "Template used to generate Observation/parameters, can use '{colName|default}' templates.")
    @EditorString.EdOptsString(lines = 4)
    private String parametersTemplate;

    private Pattern patternMissingResult;
    private boolean isVersion2;
    private SensorThingsV20Core mdl20core;
    private SensorThingsV11Sensing mdl11core;

    public RecordConverterNames() {
    }

    @Override
    public void init(SensorThingsService service) throws ImportException {
        patternMissingResult = Pattern.compile(resultMissing);
        final ModelRegistry mr = service.getModelRegistry();
        isVersion2 = mr.hasModel(SensorThingsV20Core.class);
        if (isVersion2) {
            mdl20core = mr.getModel(SensorThingsV20Core.class);
        } else {
            mdl11core = mr.getModel(SensorThingsV11Sensing.class);
        }

        if (dsm != null) {
            dsm.init(service);
        }
    }

    @Override
    public List<Entity> convert(Tuple record, ErrorLog errorLog) throws ImportException {
        if (isVersion2) {
            return convertV20(record, errorLog);
        }
        return convertV11(record, errorLog);
    }

    private List<Entity> convertV20(Tuple record, ErrorLog errorLog) throws ImportException {
        Object result;
        StringBuilder log;
        String resultString = fillTemplate(colResult, record);
        if (patternMissingResult.matcher(resultString).matches()) {
            return Collections.emptyList();
        }
        result = parseResult(resultString);
        if (result == null) {
            LOGGER.debug("No result found in column {}.", colResult);
            return Collections.emptyList();
        }

        Entity datastream = dsm.getDatastreamFor(record, errorLog);
        if (datastream == null) {
            LOGGER.debug("No datastream found for column {}", record);
            return Collections.emptyList();
        }
        if (!colUnit.isEmpty()) {
            String unitFrom = fillTemplate(colUnit, record);
            if (unitFrom == null) {
                errorLog.addError("No Unit");
                return Collections.emptyList();
            }
            AbstractDataComponent resultType = mdl20core.editDatastream(datastream)
                    .getResultType();
            if (resultType instanceof Quantity qty) {
                String unitTo = qty.getUom().getSymbol();
                result = convertResult(unitFrom, unitTo, result);
                if (result == null) {
                    LOGGER.error("Failed to convert from {} to {}.", unitFrom, unitTo);
                    return Collections.emptyList();
                }
            }
        }
        ObservationBuilder obs = mdl20core.buildObservation()
                .setResult(result)
                .setDatastream(datastream);
        log = new StringBuilder("Result: _").append(result).append("_");

        final TimeValue phenomenonTime = listToTimeObject(colPhenTime, record);
        obs.setPhenomenonTime(phenomenonTime);
        log.append(", phenomenonTime: ").append(phenomenonTime);

        if (!colResultTime.isEmpty()) {
            final TimeInstant resultTime = parseTimeInstant(fillTemplate(colResultTime, record));
            obs.setResultTime(resultTime);
            log.append(", resultTime: ").append(resultTime);
        }
        if (!colValidTime.isEmpty()) {
            final TimeInterval validTime = listToTimeObject(colValidTime, record).getInterval();
            obs.setValidTime(validTime);
            log.append(", validTime: ").append(validTime);
        }
        if (!Utils.isNullOrEmpty(parametersTemplate)) {
            String filledTemplate = Translator.fillTemplate(parametersTemplate, record, StringType.JSON, false);
            obs.setProperties(JsonUtils.jsonToProperties(filledTemplate));
        }
        LOGGER.trace("{}", log);
        LOGGER.trace("Record: {}", record);
        return Arrays.asList(obs.build());
    }

    private List<Entity> convertV11(Tuple record, ErrorLog errorLog) throws ImportException {
        Object result;
        Entity obs;
        StringBuilder log;
        String resultString = fillTemplate(colResult, record);
        if (patternMissingResult.matcher(resultString).matches()) {
            return Collections.emptyList();
        }
        result = parseResult(resultString);
        if (result == null) {
            LOGGER.debug("No result found in column {}.", colResult);
            return Collections.emptyList();
        }

        Entity datastream = dsm.getDatastreamFor(record, errorLog);
        if (datastream == null) {
            LOGGER.debug("No datastream found for column {}", record);
            return Collections.emptyList();
        }
        if (!colUnit.isEmpty()) {
            String unitFrom = fillTemplate(colUnit, record);
            if (unitFrom == null) {
                errorLog.addError("No Unit");
                return Collections.emptyList();
            }
            String unitTo = datastream.getProperty(SensorThingsV11Sensing.EP_UNITOFMEASUREMENT).getSymbol();
            result = convertResult(unitFrom, unitTo, result);
            if (result == null) {
                LOGGER.error("Failed to convert from {} to {}.", unitFrom, unitTo);
                return Collections.emptyList();
            }
        }
        obs = mdl11core.newObservation(result, datastream);
        log = new StringBuilder("Result: _").append(result).append("_");

        final TimeValue phenomenonTime = listToTimeObject(colPhenTime, record);
        obs.setProperty(SensorThingsV11Sensing.EP_PHENOMENONTIME, phenomenonTime);
        log.append(", phenomenonTime: ").append(phenomenonTime);

        if (!colResultTime.isEmpty()) {
            final TimeInstant resultTime = parseTimeInstant(fillTemplate(colResultTime, record));
            obs.setProperty(SensorThingsV11Sensing.EP_RESULTTIME, resultTime);
            log.append(", resultTime: ").append(resultTime);
        }
        if (!colValidTime.isEmpty()) {
            final TimeInterval validTime = listToTimeObject(colValidTime, record).getInterval();
            obs.setProperty(SensorThingsV11Sensing.EP_VALIDTIME, validTime);
            log.append(", validTime: ").append(validTime);
        }
        if (!Utils.isNullOrEmpty(parametersTemplate)) {
            String filledTemplate = Translator.fillTemplate(parametersTemplate, record, StringType.JSON, false);
            obs.setProperty(SensorThingsV11Sensing.EP_PARAMETERS, JsonUtils.jsonToProperties(filledTemplate));
        }
        LOGGER.trace("{}", log);
        LOGGER.trace("Record: {}", record);
        return Arrays.asList(obs);
    }

    private Object convertResult(String unitFrom, String unitTo, Object result) {
        if (unitFrom == null || unitTo == null) {
            return null;
        }
        if (unitFrom.equals(unitTo)) {
            return result;
        }
        if (converter == null) {
            LOGGER.warn("Do not know how to convert {} to {}.", unitFrom, unitTo);
            return null;
        }
        if (result instanceof BigDecimal) {
            return converter.convert(unitFrom, unitTo, (BigDecimal) result);
        }
        if (result instanceof Number) {
            return converter.convert(unitFrom, unitTo, new BigDecimal(result.toString()));
        }
        return null;
    }

    private TimeValue listToTimeObject(List<String> colList, Tuple record) throws ImportException {
        final String firstCol = colList.get(0);
        if (colList.size() == 2) {
            final String secondCol = colList.get(1);
            Duration startDuration = null;
            String start = null;
            try {
                start = fillTemplate(firstCol, record);
            } catch (IllegalArgumentException ex) {
                try {
                    startDuration = Duration.parse(firstCol);
                } catch (DateTimeParseException ex2) {
                    LOGGER.error("Column {} does not exist and is not a duration.", firstCol);
                }
            }
            Duration endDuration = null;
            String end = null;
            try {
                end = fillTemplate(secondCol, record);
            } catch (IllegalArgumentException ex) {
                try {
                    endDuration = Duration.parse(secondCol);
                } catch (DateTimeParseException ex2) {
                    LOGGER.error("Column {} does not exist and is not a duration.", secondCol);
                }
            }
            if (endDuration != null && startDuration != null) {
                throw new IllegalArgumentException("Can not have start and end be a duration.");
            }
            ZonedDateTime startTime = null;
            if (!Utils.isNullOrEmpty(start)) {
                startTime = parseTime(start).withZoneSameInstant(ZONE_Z);
            }
            ZonedDateTime endTime = null;
            if (!Utils.isNullOrEmpty(end)) {
                endTime = parseTime(end).withZoneSameInstant(ZONE_Z);
            }
            if (startTime != null && endTime == null) {
                // Not an interval after all.
                return TimeValue.create(startTime);
            } else if (startTime != null && endTime != null) {
                return TimeValue.create(startTime, endTime);
            } else if (startTime != null && endDuration != null) {
                return TimeValue.create(startTime, startTime.plus(endDuration));
            } else if (startDuration != null && endTime != null) {
                return TimeValue.create(endTime.minus(startDuration), endTime);
            } else {
                throw new IllegalArgumentException("Don't know how to deal with this combination of time and duration.");
            }
        } else {
            return TimeValue.create(parseTime(fillTemplate(firstCol, record)).withZoneSameInstant(ZONE_Z));
        }
    }

    private TimeInstant parseTimeInstant(String value) {
        ZonedDateTime zdt = parseTime(value);
        return TimeInstant.create(zdt);
    }

    private ZonedDateTime parseTime(String value) throws ImportException {
        try {
            if (timeParser != null) {
                ZonedDateTime zdt = timeParser.parse(value);
                return zdt;
            }
        } catch (Exception e) {
            LOGGER.debug("Failed to parse time using configured timeParser.", e);
            // Not a ZonedDateTime
        }
        try {
            return ZonedDateTime.parse(value);
        } catch (Exception e) {
            // Not a timeObject
        }
        try {
            return parseTimestamp(value);
        } catch (ImportException e) {
            // Not anything we know!
            LOGGER.debug("Failed to parse {} to a time: {}", value, e.getMessage());
            throw new ImportException("Time value " + value + " could not be parsed as a time.");
        }
    }

    private ZonedDateTime parseTimestamp(String value) throws ImportException {
        try {
            long longValue = Long.parseLong(value);
            Calendar cal = Calendar.getInstance();
            cal.setTimeInMillis(1000 * longValue);
            return ZonedDateTime.ofInstant(cal.toInstant(), ZoneId.systemDefault());
        } catch (NumberFormatException e) {
            LOGGER.debug("Failed to parse {} to a time: {}", value, e.getMessage());
            throw new ImportException("Could not parse time value " + value);
        }
    }

    private Object parseResult(String resultString) {
        if (resultParser != null) {
            return resultParser.parse(resultString);
        }
        try {
            return Integer.valueOf(resultString);
        } catch (NumberFormatException e) {
            LOGGER.trace("Not an Integer.");
        }
        try {
            return Long.valueOf(resultString);
        } catch (NumberFormatException e) {
            LOGGER.trace("Not a long.");
        }
        try {
            return new BigDecimal(resultString);
        } catch (NumberFormatException e) {
            LOGGER.trace("Not a BigDecimal.");
        }
        if (resultString.isEmpty()) {
            return null;
        }
        if ("null".equalsIgnoreCase(resultString)) {
            return null;
        }
        if (resultString.endsWith("%")) {
            Object testResult = parseResult(resultString.substring(0, resultString.length() - 1));
            if (testResult instanceof Double || testResult instanceof Long) {
                return testResult;
            }
        }

        return resultString;
    }

}
