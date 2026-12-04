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
package de.fraunhofer.iosb.ilt.sensorthingsimporter;

import de.fraunhofer.iosb.ilt.configurable.AnnotatedConfigurable;
import de.fraunhofer.iosb.ilt.configurable.annotations.ConfigurableClass;
import de.fraunhofer.iosb.ilt.configurable.annotations.ConfigurableField;
import de.fraunhofer.iosb.ilt.configurable.editor.EditorBoolean;
import de.fraunhofer.iosb.ilt.configurable.editor.EditorInt;
import de.fraunhofer.iosb.ilt.configurable.editor.EditorString;
import de.fraunhofer.iosb.ilt.configurable.editor.EditorSubclass;
import de.fraunhofer.iosb.ilt.frostclient.SensorThingsService;
import de.fraunhofer.iosb.ilt.frostclient.auth.AuthMethod;
import de.fraunhofer.iosb.ilt.frostclient.exception.ServiceFailureException;
import de.fraunhofer.iosb.ilt.frostclient.model.Entity;
import de.fraunhofer.iosb.ilt.frostclient.model.ModelRegistry;
import de.fraunhofer.iosb.ilt.frostclient.model.property.NavigationPropertyEntity;
import de.fraunhofer.iosb.ilt.frostclient.models.CommonProperties;
import de.fraunhofer.iosb.ilt.frostclient.models.SensorThingsV11MultiDatastream;
import de.fraunhofer.iosb.ilt.frostclient.models.SensorThingsV11Sensing;
import de.fraunhofer.iosb.ilt.frostclient.models.SensorThingsV20Core;
import de.fraunhofer.iosb.ilt.frostclient.models.ext.DataArrayDocument;
import de.fraunhofer.iosb.ilt.frostclient.models.ext.DataArrayValue;
import de.fraunhofer.iosb.ilt.frostclient.models.ext.DataArrayValue.DaArProperty;
import de.fraunhofer.iosb.ilt.frostclient.models.ext.JsonArrayDocument;
import de.fraunhofer.iosb.ilt.frostclient.models.ext.JsonArrayValue;
import de.fraunhofer.iosb.ilt.frostclient.models.ext.JsonArrayValue.JaArProperty;
import de.fraunhofer.iosb.ilt.frostclient.models.ext.TimeValue;
import de.fraunhofer.iosb.ilt.sensorthingsimporter.utils.FrostUtils;
import java.net.MalformedURLException;
import java.net.URL;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.http.impl.conn.PoolingHttpClientConnectionManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Uploads Observations to a STA service.
 */
@ConfigurableClass
public class ObservationUploader implements AnnotatedConfigurable<Object, Object> {

    private static final Logger LOGGER = LoggerFactory.getLogger(ObservationUploader.class);

    @ConfigurableField(editor = EditorString.class,
            label = "Service URL", description = "The url of the server to import into.")
    @EditorString.EdOptsString(dflt = "http://localhost:8080/FROST-Server/v1.0")
    private String serviceUrl;

    @ConfigurableField(editor = EditorSubclass.class,
            label = "Auth Method", description = "The authentication method the service uses.",
            optional = true)
    @EditorSubclass.EdOptsSubclass(
            iface = AuthMethod.class)
    private AuthMethod authMethod;

    private static final String DESC_USE_DATAARRAYS = "Use the SensorThingsAPI DataArray extension to post Observations. "
            + "This is much more efficient when posting many observations. "
            + "The number of items grouped together is determined by the messageInterval setting.";
    @ConfigurableField(editor = EditorBoolean.class,
            label = "Use DataArrays",
            description = DESC_USE_DATAARRAYS)
    @EditorBoolean.EdOptsBool()
    private boolean useDataArrays;

    @ConfigurableField(editor = EditorInt.class, optional = true,
            label = "Max Batch", description = "The maximum number of items to send in a batch")
    @EditorInt.EdOptsInt(dflt = 1_000, min = 0, max = Integer.MAX_VALUE, step = 1)
    private int maxBatch;

    private SensorThingsService service;
    private boolean isVersion2;
    private SensorThingsV20Core mdl20core;
    private SensorThingsV11Sensing mdl11core;
    private SensorThingsV11MultiDatastream mdlMds;
    private boolean noAct = false;
    private NavigationPropertyEntity npObservationDatastream;

    private final ThreadLocal<Map<Entity, DataArrayValue>> davMaps = new ThreadLocal<>() {
        @Override
        protected Map<Entity, DataArrayValue> initialValue() {
            return new HashMap<>();
        }
    };
    private final ThreadLocal<Map<Entity, JsonArrayValue>> javMaps = new ThreadLocal<>() {
        @Override
        protected Map<Entity, JsonArrayValue> initialValue() {
            return new HashMap<>();
        }
    };
    private final Set<Entity> activeDatastreams = new ConcurrentSkipListSet<>(new EntityComparator());

    private final AtomicLong inserted = new AtomicLong();
    private final AtomicLong updated = new AtomicLong();
    private final AtomicLong deleted = new AtomicLong();
    private final AtomicLong queued = new AtomicLong();

    public SensorThingsService getService() throws MalformedURLException {
        if (service == null) {
            service = new SensorThingsService()
                    .setBaseUrl(new URL(serviceUrl));
            PoolingHttpClientConnectionManager cm = new PoolingHttpClientConnectionManager();
            cm.setDefaultMaxPerRoute(100);
            cm.setMaxTotal(200);
            service.getClientBuilder().setConnectionManager(cm);
            service.rebuildHttpClient();
            if (authMethod != null) {
                authMethod.setAuth(service);
            }
        }
        service.init();
        final ModelRegistry mr = service.getModelRegistry();
        isVersion2 = mr.hasModel(SensorThingsV20Core.class);
        if (isVersion2) {
            mdl20core = mr.getModel(SensorThingsV20Core.class);
            npObservationDatastream = mdl20core.npObservationDatastream;
        } else {
            mdl11core = mr.getModel(SensorThingsV11Sensing.class);
            npObservationDatastream = mdl11core.npObservationDatastream;
            mdlMds = mr.getModel(SensorThingsV11MultiDatastream.class);
        }
        return service;
    }

    public void setNoAct(boolean noAct) {
        this.noAct = noAct;
    }

    public long getInserted() {
        return inserted.get();
    }

    public long getUpdated() {
        return updated.get();
    }

    public long getDeleted() {
        return deleted.get();
    }

    public void addObservation(Entity obs) throws ServiceFailureException {
        if (obs.primaryKeyFullySet() && !noAct) {
            service.update(obs);
            updated.incrementAndGet();
        } else if (!useDataArrays && !noAct) {
            service.create(obs);
            inserted.incrementAndGet();
        } else if (useDataArrays) {
            addToArray(obs);
        }
    }

    private void addToArray(Entity observation) throws ServiceFailureException {
        if (isVersion2) {
            addToJsonArray(observation);
        } else {
            addToDataArray(observation);
        }
    }

    private void addToDataArray(Entity observation) throws ServiceFailureException {
        Entity ds = observation.getProperty(npObservationDatastream);
        if (ds == null && mdlMds != null) {
            ds = observation.getProperty(mdlMds.npObservationMultidatastream);
        }
        if (ds == null) {
            throw new IllegalArgumentException("Observation must have a (Multi)Datastream.");
        }
        findDataArrayValue(ds, observation)
                .addObservation(observation);
        long newqueue = queued.incrementAndGet();
        if (newqueue >= maxBatch) {
            sendDataArray();
        }
    }

    private void addToJsonArray(Entity observation) throws ServiceFailureException {
        Entity ds = observation.getProperty(npObservationDatastream);
        if (ds == null) {
            throw new IllegalArgumentException("Observation must have a (Multi)Datastream.");
        }
        findJsonArrayValue(ds, observation)
                .addObservation(observation);
        long newqueue = queued.incrementAndGet();
        if (newqueue >= maxBatch) {
            sendJsonArray();
        }
    }

    private DataArrayValue findDataArrayValue(Entity ds, Entity o) {
        final Map<Entity, DataArrayValue> davMap = davMaps.get();
        DataArrayValue dav = davMap.get(ds);
        if (dav == null) {
            dav = new DataArrayValue(ds, getDataArrayProperties(o));
            activeDatastreams.add(ds);
            davMap.put(ds, dav);
        }
        return dav;
    }

    private JsonArrayValue findJsonArrayValue(Entity ds, Entity o) {
        final Map<Entity, JsonArrayValue> javMap = javMaps.get();
        JsonArrayValue jav = javMap.get(ds);
        if (jav == null) {
            jav = new JsonArrayValue(ds, getJsonArrayProperties(o));
            activeDatastreams.add(ds);
            javMap.put(ds, jav);
        }
        return jav;
    }

    public long sendArray() throws ServiceFailureException {
        if (isVersion2) {
            return sendJsonArray();
        } else {
            return sendDataArray();
        }
    }

    private long sendDataArray() throws ServiceFailureException {
        final Map<Entity, DataArrayValue> davMap = davMaps.get();
        Set<Entity> sentDatastreams = davMap.keySet();
        if (!noAct && !davMap.isEmpty()) {
            DataArrayDocument dad = new DataArrayDocument();
            dad.getValue().addAll(davMap.values());
            List<String> locations = dad.create(service);
            long error = locations.stream().filter(
                    location -> location.startsWith("error")).count();
            if (error > 0) {
                Optional<String> first = locations.stream().filter(location -> location.startsWith("error")).findFirst();
                LOGGER.warn("Failed to insert {} Observations. First error: {}", error, first);
            }
            long nonError = locations.size() - error;
            inserted.addAndGet(nonError);
        }
        queued.set(0);
        if (!sentDatastreams.isEmpty() && !activeDatastreams.removeAll(sentDatastreams)) {
            LOGGER.error("Datastream not registered!");
        }
        davMap.clear();
        return inserted.get();
    }

    private long sendJsonArray() throws ServiceFailureException {
        final Map<Entity, JsonArrayValue> javMap = javMaps.get();
        Set<Entity> sentDatastreams = javMap.keySet();
        if (!noAct && !javMap.isEmpty()) {
            JsonArrayDocument jad = new JsonArrayDocument();
            jad.getValue().addAll(javMap.values());
            List<String> locations = jad.create(service);
            long error = locations.stream().filter(
                    location -> location.startsWith("error")).count();
            if (error > 0) {
                Optional<String> first = locations.stream().filter(location -> location.startsWith("error")).findFirst();
                LOGGER.warn("Failed to insert {} Observations. First error: {}", error, first);
            }
            long nonError = locations.size() - error;
            inserted.addAndGet(nonError);
        }
        queued.set(0);
        if (!sentDatastreams.isEmpty() && !activeDatastreams.removeAll(sentDatastreams)) {
            LOGGER.error("Datastream not registered!");
        }
        javMap.clear();
        return inserted.get();
    }

    public void delete(List<Entity> entities, int threads) throws ServiceFailureException {
        deleted.addAndGet(entities.size());
        new FrostUtils(entities.get(0).getService()).delete(entities, threads);
    }

    /**
     * Check if there are Observations being cached, but not sent, for the given
     * (Multi)Datastream.
     *
     * @param entity The Datastream or MultiDatastream to check for.
     * @return true if any Thread currently holds Observations for the given
     * (Multi)Datastream.
     */
    public boolean isActive(Entity entity) {
        return activeDatastreams.contains(entity);
    }

    private Set<DaArProperty> getDataArrayProperties(Entity o) {
        Set<DaArProperty> value = new HashSet<>();
        value.add(DaArProperty.Result);
        if (o.isSetProperty(SensorThingsV11Sensing.EP_PHENOMENONTIME)) {
            value.add(DaArProperty.PhenomenonTime);
        }
        if (o.isSetProperty(SensorThingsV11Sensing.EP_RESULTTIME)) {
            value.add(DaArProperty.ResultTime);
        }
        if (o.isSetProperty(SensorThingsV11Sensing.EP_RESULTQUALITY)) {
            value.add(DaArProperty.ResultQuality);
        }
        if (o.isSetProperty(SensorThingsV11Sensing.EP_PARAMETERS)) {
            value.add(DaArProperty.Parameters);
        }
        if (o.isSetProperty(SensorThingsV11Sensing.EP_VALIDTIME)) {
            value.add(DaArProperty.ValidTime);
        }
        return value;
    }

    private Set<JaArProperty> getJsonArrayProperties(Entity o) {
        Set<JsonArrayValue.JaArProperty> value = new HashSet<>();
        value.add(JaArProperty.Result);
        if (o.isSetProperty(SensorThingsV11Sensing.EP_PHENOMENONTIME)) {
            TimeValue phenTime = o.getProperty(SensorThingsV20Core.EP_PHENOMENONTIME);
            value.add(JaArProperty.PhenomenonTimeStart);
            if (phenTime.isInterval()) {
                value.add(JaArProperty.PhenomenonTimeEnd);
            }
        }
        if (o.isSetProperty(SensorThingsV20Core.EP_RESULTTIME)) {
            value.add(JaArProperty.ResultTime);
        }
        if (o.isSetProperty(CommonProperties.EP_PROPERTIES)) {
            value.add(JaArProperty.Properties);
        }
        if (o.isSetProperty(SensorThingsV20Core.EP_VALIDTIME)) {
            value.add(JaArProperty.ValidTime);
        }
        return value;
    }

    public static final class EntityComparator implements Comparator<Entity> {

        public EntityComparator() {
        }

        @Override
        public int compare(Entity o1, Entity o2) {
            int ids = o1.getPrimaryKeyValues().compareTo(o2.getPrimaryKeyValues());
            if (ids != 0) {
                return ids;
            }
            return o1.getType().compareTo(o2.getType());
        }
    }
}
