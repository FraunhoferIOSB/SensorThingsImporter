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

import static de.fraunhofer.iosb.ilt.frostclient.models.CommonProperties.EP_PROPERTIES;

import de.fraunhofer.iosb.ilt.configurable.annotations.ConfigurableField;
import de.fraunhofer.iosb.ilt.configurable.editor.EditorClass;
import de.fraunhofer.iosb.ilt.configurable.editor.EditorString;
import de.fraunhofer.iosb.ilt.frostclient.SensorThingsService;
import de.fraunhofer.iosb.ilt.frostclient.exception.ServiceFailureException;
import de.fraunhofer.iosb.ilt.frostclient.model.Entity;
import de.fraunhofer.iosb.ilt.frostclient.model.EntitySet;
import de.fraunhofer.iosb.ilt.frostclient.model.EntityType;
import de.fraunhofer.iosb.ilt.frostclient.model.ModelRegistry;
import de.fraunhofer.iosb.ilt.frostclient.models.SensorThingsV11Sensing;
import de.fraunhofer.iosb.ilt.frostclient.models.SensorThingsV20Core;
import de.fraunhofer.iosb.ilt.frostclient.models.ext.UnitOfMeasurement;
import de.fraunhofer.iosb.ilt.frostclient.models.swecommon.simple.Quantity;
import de.fraunhofer.iosb.ilt.frostclient.query.Query;
import de.fraunhofer.iosb.ilt.frostclient.utils.StringHelper;
import de.fraunhofer.iosb.ilt.sensorthingsimporter.ImportException;
import de.fraunhofer.iosb.ilt.sensorthingsimporter.utils.ErrorLog;
import de.fraunhofer.iosb.ilt.sensorthingsimporter.utils.FrostUtils;
import de.fraunhofer.iosb.ilt.sensorthingsimporter.utils.JsonUtils;
import de.fraunhofer.iosb.ilt.sensorthingsimporter.utils.Translator;
import de.fraunhofer.iosb.ilt.sensorthingsimporter.utils.Translator.StringType;
import java.util.HashMap;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Generates Datastreams from a Tuple.
 */
public class DataStreamGeneratorNames implements DatastreamGenerator {

    private static final Logger LOGGER = LoggerFactory.getLogger(DataStreamGeneratorNames.class.getName());

    @ConfigurableField(editor = EditorString.class,
            label = "Thing Filter", description = "A filter that will be used to find the Thing for the Datastream to create. Example: name eq {nameColumn}")
    @EditorString.EdOptsString(dflt = "", lines = 1)
    private String filterThing;

    @ConfigurableField(editor = EditorClass.class, optional = true,
            label = "ThingGen", description = "Thing Generator")
    @EditorClass.EdOptsClass(clazz = EntityGenerator.class, dfltIsNull = true)
    private EntityGenerator generatorThing;

    @ConfigurableField(editor = EditorClass.class, optional = true,
            label = "UFoiGen", description = "U-FoI Generator")
    @EditorClass.EdOptsClass(clazz = EntityGenerator.class, dfltIsNull = true)
    private EntityGenerator generatorUFoi;

    @ConfigurableField(editor = EditorString.class,
            label = "Sensor Filter", description = "A filter that will be used to find the Sensor for the Datastream to create. Example: name eq {nameColumn}")
    @EditorString.EdOptsString(dflt = "", lines = 1)
    private String filterSensor;

    @ConfigurableField(editor = EditorClass.class, optional = true,
            label = "SensorGen", description = "Sensor Generator")
    @EditorClass.EdOptsClass(clazz = EntityGenerator.class, dfltIsNull = true)
    private EntityGenerator generatorSensor;

    @ConfigurableField(editor = EditorString.class,
            label = "ObsProp Filter", description = "A filter that will be used to find the ObservedProperty for the Datastream to create. Example: name eq {nameColumn}")
    @EditorString.EdOptsString(dflt = "", lines = 1)
    private String filterObsProp;

    @ConfigurableField(editor = EditorClass.class, optional = true,
            label = "ObsPropGen", description = "Observed Property Generator")
    @EditorClass.EdOptsClass(clazz = EntityGenerator.class, dfltIsNull = true)
    private EntityGenerator generatorObsProp;

    @ConfigurableField(editor = EditorString.class,
            label = "Name", description = "The name")
    @EditorString.EdOptsString(dflt = "{nameColumn}", lines = 1)
    private String templateName;

    @ConfigurableField(editor = EditorString.class,
            label = "Description", description = "The description")
    @EditorString.EdOptsString(dflt = "{descColumn}", lines = 1)
    private String templateDescription;

    @ConfigurableField(editor = EditorString.class,
            label = "Definition", description = "The definition")
    @EditorString.EdOptsString(dflt = "{defColumn}", lines = 1)
    private String templateDefinition;

    @ConfigurableField(editor = EditorString.class,
            label = "Properties", description = "Template used to generate properties.")
    @EditorString.EdOptsString(lines = 4)
    private String templateProperties;

    @ConfigurableField(editor = EditorString.class,
            label = "UoM Name", description = "The name of the Unit Of Measurement")
    @EditorString.EdOptsString(dflt = "{column}", lines = 1)
    private String templateUomName;

    @ConfigurableField(editor = EditorString.class,
            label = "UoM Symbol", description = "The symbol of the Unit Of Measurement")
    @EditorString.EdOptsString(dflt = "{column}", lines = 1)
    private String templateUomSymbol;

    @ConfigurableField(editor = EditorString.class,
            label = "UoM Definition", description = "The definition of the Unit Of Measurement")
    @EditorString.EdOptsString(dflt = "{column}", lines = 1)
    private String templateUomDef;

    @ConfigurableField(editor = EditorString.class,
            label = "Obs Type", description = "The type of observations")
    @EditorString.EdOptsString(dflt = "http://www.opengis.net/def/observationType/OGC-OM/2.0/OM_Measurement", lines = 1)
    private String templateObsType;

    private final Map<String, Entity> cacheThings = new HashMap<>();
    private final Map<String, Entity> cacheSensors = new HashMap<>();
    private final Map<String, Entity> cacheObsProps = new HashMap<>();
    private final Map<String, Entity> cacheFeatures = new HashMap<>();

    private SensorThingsService service;
    private FrostUtils frostUtils;
    private boolean isVersion2;
    private SensorThingsV20Core mdl20core;
    private SensorThingsV11Sensing mdl11core;
    private EntityType etFeature;
    private EntityType etSensor;
    private EntityType etObsProp;
    private EntityType etThing;

    @Override
    public void init(SensorThingsService service) throws ImportException {
        this.service = service;
        frostUtils = new FrostUtils(service);
        final ModelRegistry mr = service.getModelRegistry();

        isVersion2 = mr.hasModel(SensorThingsV20Core.class);
        if (isVersion2) {
            mdl20core = mr.getModel(SensorThingsV20Core.class);
            etFeature = mdl20core.etFeature;
            etSensor = mdl20core.etSensor;
            etObsProp = mdl20core.etObservedProperty;
            etThing = mdl20core.etThing;
        } else {
            mdl11core = mr.getModel(SensorThingsV11Sensing.class);
            etFeature = mdl11core.etFeatureOfInterest;
            etSensor = mdl11core.etSensor;
            etObsProp = mdl11core.etObservedProperty;
            etThing = mdl11core.etThing;
        }

        initGenerator(generatorObsProp);
        initGenerator(generatorSensor);
        initGenerator(generatorThing);
        initGenerator(generatorUFoi);
    }

    private void initGenerator(EntityGenerator gen) {
        if (gen != null) {
            gen.init(service);
        }
    }

    @Override
    public Entity createDatastreamFor(Tuple record, ErrorLog errorLog) throws ImportException {
        Entity thing = getThingFor(record, errorLog);
        Entity sensor = getSensorFor(record, errorLog);
        Entity obsProp = getObsPropFor(record, errorLog);
        if (thing == null || sensor == null || obsProp == null) {
            return null;
        }
        Entity ds;
        final String name = Translator.fillTemplate(templateName, record, StringType.PLAIN, true);
        final String propertiesString = Translator.fillTemplate(templateProperties, record, StringType.JSON, false);
        final String description = Translator.fillTemplate(templateDescription, record, StringType.PLAIN, true);
        final String definition = Translator.fillTemplate(templateDefinition, record, StringType.PLAIN, true);
        if (isVersion2) {
            Entity uFoi = getUFoiFor(record, errorLog);
            ds = mdl20core.buildDatastream()
                    .setThing(thing)
                    .setSensor(sensor)
                    .addUltimateFoi(uFoi)
                    .setName(name)
                    .setDescription(description)
                    .setDefinition(definition)
                    .setProperties(JsonUtils.jsonToProperties(propertiesString))
                    .setResultType(new Quantity()
                            .setDefinition(obsProp.getSelfLink(false))
                            .setUom(SensorThingsV20Core.buildUnit()
                                    .setSymbol(Translator.fillTemplate(templateUomSymbol, record, StringType.PLAIN, true))
                                    .setLabel(Translator.fillTemplate(templateUomName, record, StringType.PLAIN, true))
                                    .setCode(Translator.fillTemplate(templateUomDef, record, StringType.PLAIN, true))
                                    .build()))
                    .build();

        } else {
            UnitOfMeasurement uom = new UnitOfMeasurement(
                    Translator.fillTemplate(templateUomName, record, StringType.PLAIN, true),
                    Translator.fillTemplate(templateUomSymbol, record, StringType.PLAIN, true),
                    Translator.fillTemplate(templateUomDef, record, StringType.PLAIN, true));
            ds = mdl11core.newDatastream(name, description,
                    Translator.fillTemplate(templateObsType, record, StringType.PLAIN, true),
                    uom)
                    .setProperty(EP_PROPERTIES, JsonUtils.jsonToProperties(propertiesString))
                    .setProperty(mdl11core.npDatastreamThing, thing)
                    .setProperty(mdl11core.npDatastreamSensor, sensor)
                    .setProperty(mdl11core.npDatastreamObservedproperty, obsProp);
        }
        try {
            frostUtils.create(ds);
        } catch (ServiceFailureException ex) {
            throw new ImportException("Failed to create Datastream", ex);
        }
        return ds;
    }

    public Entity getEntityFor(Tuple record, EntityType et, Map<String, Entity> ec, EntityGenerator generator, String filterTemplate, ErrorLog errorLog) throws ImportException {
        if (generator != null) {
            return generator.getFor(record);
        }
        if (StringHelper.isNullOrEmpty(filterTemplate)) {
            return null;
        }
        try {
            String filter = Translator.fillTemplate(filterTemplate, record, StringType.URL, true);
            Entity t = getEntityFor(et, ec, filter, errorLog);
            return t;
        } catch (ServiceFailureException ex) {
            LOGGER.error("Failed to fetch datastream.", ex);
            throw new IllegalArgumentException(ex);
        }
    }

    private Entity getEntityFor(EntityType et, Map<String, Entity> ec, String filter, ErrorLog errorLog) throws ServiceFailureException, ImportException {
        Entity t = ec.get(filter);
        if (t != null) {
            return t;
        }
        if (ec.containsKey(filter)) {
            // We previously had found nothing. Don't search again.
            return null;
        }
        Query query = service.query(et).filter(filter);
        EntitySet streams = query.list();
        if (streams.size() > 1) {
            LOGGER.error("Found incorrect number of {}: {} for filter: {}", et, streams.size(), filter);
            throw new ImportException("Found incorrect number of " + et + ": " + streams.size() + " for filter: " + filter);
        } else if (!streams.isEmpty()) {
            t = streams.iterator().next();
            LOGGER.debug("Found {} for filter {}.", t, filter);
        }
        if (t == null) {
            LOGGER.error("Found no {} for filter: {}.", et, filter);
            errorLog.addError(et + " not found");
        }
        ec.put(filter, t);
        return t;
    }

    public Entity getThingFor(Tuple record, ErrorLog errorLog) throws ImportException {
        return getEntityFor(record, etThing, cacheThings, generatorThing, filterThing, errorLog);
    }

    public Entity getUFoiFor(Tuple record, ErrorLog errorLog) throws ImportException {
        return getEntityFor(record, etFeature, cacheFeatures, generatorUFoi, null, errorLog);
    }

    public Entity getSensorFor(Tuple record, ErrorLog errorLog) throws ImportException {
        return getEntityFor(record, etSensor, cacheSensors, generatorSensor, filterSensor, errorLog);
    }

    public Entity getObsPropFor(Tuple record, ErrorLog errorLog) throws ImportException {
        return getEntityFor(record, etObsProp, cacheObsProps, generatorObsProp, filterObsProp, errorLog);
    }

}
