package de.uksh.medic.etl;

import ca.uhn.fhir.context.FhirContext;
import ca.uhn.fhir.rest.client.apache.ApacheRestfulClientFactory;
import ca.uhn.fhir.rest.client.api.IGenericClient;
import ca.uhn.fhir.rest.client.exceptions.FhirClientConnectionException;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.dataformat.xml.XmlMapper;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.nedap.archie.json.JacksonUtil;
import com.nedap.archie.rm.composition.Composition;
import com.nedap.archie.rm.datavalues.DvText;
import com.nedap.archie.rm.ehr.EhrStatus;
import com.nedap.archie.rm.generic.PartySelf;
import com.nedap.archie.rm.support.identification.HierObjectId;
import com.nedap.archie.rm.support.identification.ObjectVersionId;
import com.nedap.archie.rm.support.identification.PartyRef;
import de.uksh.medic.etl.jobs.FhirResolver;
import de.uksh.medic.etl.jobs.mdr.centraxx.CxxMdrAttributes;
import de.uksh.medic.etl.jobs.mdr.centraxx.CxxMdrConvert;
import de.uksh.medic.etl.jobs.mdr.centraxx.CxxMdrItemSet;
import de.uksh.medic.etl.jobs.mdr.centraxx.CxxMdrLogin;
import de.uksh.medic.etl.model.MappingAttributes;
import de.uksh.medic.etl.model.mdr.centraxx.CxxItemSet;
import de.uksh.medic.etl.model.mdr.centraxx.RelationConvert;
import de.uksh.medic.etl.openehrmapper.EHRParser;
import de.uksh.medic.etl.openehrmapper.Generator;
import de.uksh.medic.etl.settings.ConfigurationLoader;
import de.uksh.medic.etl.settings.CxxMdrSettings;
import de.uksh.medic.etl.settings.Mapping;
import de.uksh.medic.etl.settings.ServerCheckSettings;
import de.uksh.medic.etl.settings.Settings;
import groovy.lang.Binding;
import groovy.lang.GroovyClassLoader;
import groovy.lang.Script;
import java.io.BufferedWriter;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileWriter;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.KeyStoreException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.xml.namespace.QName;
import javax.xml.xpath.XPathExpressionException;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.xmlbeans.XmlException;
import org.apache.xmlbeans.XmlOptions;
import org.ehrbase.openehr.sdk.client.openehrclient.OpenEhrClientConfig;
import org.ehrbase.openehr.sdk.client.openehrclient.defaultrestclient.DefaultRestClient;
import org.ehrbase.openehr.sdk.generator.commons.aql.query.Query;
import org.ehrbase.openehr.sdk.response.dto.QueryResponseData;
import org.ehrbase.openehr.sdk.util.exception.WrongStatusCodeException;
import org.openehr.schemas.v1.OPERATIONALTEMPLATE;
import org.tinylog.Logger;

public final class MedicEtlToolkit {

    private static final Cache<String, Object> SPEED = Caffeine.newBuilder()
            .expireAfterAccess(60, TimeUnit.SECONDS).build();
    private static final Map<String, Map<String, MappingAttributes>> FHIR_ATTRIBUTES = new HashMap<>();
    private static final Map<String, Object> OPENEHR_ATTRIBUTES = new HashMap<>();
    private static final Map<String, MappingAttributes> AQLS = new HashMap<>();
    private static final Map<String, EHRParser> PARSERS = new HashMap<>();
    private static final Map<String, Class<? extends Script>> GROOVY_SCRIPTS = new HashMap<>();
    private static GroovyClassLoader groovyClassLoader;
    private static Integer i = 0;
    private static final int DEFAULT_RECONNECT_DELAY_MS = 1000;
    private static final int MAX_RECONNECT_DELAY_MS = 30000;
    private static final int FHIR_CONNECT_TIMEOUT_MS = 10000;
    private static final int FHIR_READ_TIMEOUT_MS = 30000;
    private static final int MAX_CAUSE_DEPTH = 10;
    private static DefaultRestClient openEhrClient;
    private static Map<String, Object> openehrDatatypes = new HashMap<>();
    private static FhirResolver fr;
    private static UtilMethods um = new UtilMethods();
    private static IGenericClient fc;
    private static IGenericClient fhirTsClient;

    private MedicEtlToolkit() {
    }

    @SuppressWarnings({ "IllegalCatch", "MethodLength" })
    public static void main(String[] args) throws IOException, KeyStoreException, GeneralSecurityException {
        InputStream settingsYaml = ClassLoader.getSystemClassLoader().getResourceAsStream("settings.yml");
        if (args.length == 1) {
            settingsYaml = new FileInputStream(args[0]);
        }

        ConfigurationLoader configLoader = new ConfigurationLoader();
        configLoader.loadConfiguration(settingsYaml, Settings.class);

        // Initialize FHIR terminology server client
        fr = new FhirResolver();
        fhirTsClient = FhirResolver.getTerminologyClient();

        if (ServerAvailability.isConfigured(ServerAvailability.ServerKind.FHIR_SERVER)) {
            FhirContext fcCtx = FhirContext.forR4();
            ApacheRestfulClientFactory factory = new ApacheRestfulClientFactory(fcCtx);
            factory.setConnectTimeout(FHIR_CONNECT_TIMEOUT_MS);
            factory.setSocketTimeout(FHIR_READ_TIMEOUT_MS);

            if (Settings.getFhirServerKeystore() != null) {

                KeyStore keyStore = KeyStore.getInstance("PKCS12");
                try (InputStream is = new FileInputStream(Settings.getFhirServerKeystore())) {
                    keyStore.load(is, Settings.getFhirServerKeystorePassword().toCharArray());
                }

                KeyManagerFactory kmf = KeyManagerFactory.getInstance(
                        KeyManagerFactory.getDefaultAlgorithm());
                kmf.init(keyStore, Settings.getFhirServerKeystorePassword().toCharArray());

                SSLContext sslContext = SSLContext.getInstance("TLS");
                sslContext.init(kmf.getKeyManagers(), null, null);

                // Timeouts must be set on the client itself: a client assigned to the factory
                // overrides the timeout settings of the factory.
                RequestConfig requestConfig = RequestConfig.custom()
                        .setConnectTimeout(FHIR_CONNECT_TIMEOUT_MS)
                        .setConnectionRequestTimeout(FHIR_CONNECT_TIMEOUT_MS)
                        .setSocketTimeout(FHIR_READ_TIMEOUT_MS)
                        .build();

                CloseableHttpClient httpClient = HttpClients.custom()
                        .setSSLContext(sslContext)
                        .setDefaultRequestConfig(requestConfig)
                        .build();

                factory.setHttpClient(httpClient);
            }

            fcCtx.setRestfulClientFactory(factory);
            fc = fcCtx.newRestfulGenericClient(Settings.getFhirServerUrl().toString());
        }

        CxxMdrSettings mdrSettings = Settings.getCxxmdr();
        if (mdrSettings != null) {
            CxxMdrLogin.login(mdrSettings);
        }

        URI ehrBaseUrl = Settings.getOpenEhrUrl();
        if (ehrBaseUrl != null && Settings.getOpenEhrUser() != null && Settings.getOpenEhrPassword() != null) {
            String credentials = ehrBaseUrl.toString();
            ehrBaseUrl = URI.create(credentials.replace("://",
                    "://" + URLEncoder.encode(Settings.getOpenEhrUser(), StandardCharsets.UTF_8) + ":"
                            + URLEncoder.encode(Settings.getOpenEhrPassword(), StandardCharsets.UTF_8)
                            + "@"));
        }

        openEhrClient = new DefaultRestClient(new OpenEhrClientConfig(ehrBaseUrl));

        // Initialize the availability checks for the openEHR server and the two FHIR servers
        ServerCheckSettings serverCheck = Settings.getServerCheck();
        ServerAvailability.configure(serverCheck.getProbeTimeoutMs(), serverCheck.getRetries());
        ServerAvailability.init(openEhrClient, fc, fhirTsClient);
        if (serverCheck.isEnabled()) {
            ServerAvailability.logConfiguration();
        } else {
            Logger.info("Server availability checks are disabled (serverCheck.enabled: false)");
        }

        ObjectMapper mapper;
        JsonMapper jm = new JsonMapper();

        if ("xml".equals(Settings.getMode())) {
            mapper = new XmlMapper();
        } else {
            mapper = jm;
        }

        Settings.getMapping().values().forEach(m -> m.forEach(n -> initializeAttribute(n, jm)));

        spark.Spark.get("/health", (request, response) -> {
            response.type("application/json");
            return "{\"msgsPerMinute\": " + SPEED.estimatedSize()
                    + ", \"cacheSize\": " + fr.getCacheSize()
                    + ", \"servers\": " + ServerAvailability.statusJson() + "}";
        });

        Logger.info("MedicEtlToolkit started!");

        if (Settings.getKafka().getUrl() == null || Settings.getKafka().getUrl().isEmpty()) {
            Logger.debug("Kafka URL not set, loading local file");
            // Local files are data to process, so processing waits for all servers
            awaitServersIfEnabled(serverCheck);
            File[] files = new File(Settings.getTestDataDir()).listFiles();
            for (File f : files) {
                if (f.isDirectory()) {
                    continue;
                }
                Map<String, Object> entries = mapper.readValue(f, new TypeReference<LinkedHashMap<String, Object>>() {
                });
                Map<String, Object> map = new LinkedHashMap<>();
                Map<String, Object> cache = new LinkedHashMap<>();
                map.put("datalake_id", entries.get("datalake_id"));
                walkTree(entries.entrySet(), 1, "", map, cache);
                SPEED.put(UUID.randomUUID().toString(), "success");
            }
            System.exit(0);
        }

        int reconnectDelay = DEFAULT_RECONNECT_DELAY_MS;
        while (true) {
            try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(KafkaUtils.getConsumerProperties());
                    KafkaProducer<String, String> producer = new KafkaProducer<>(KafkaUtils.getProducerProperties())) {
                final Thread mainThread = Thread.currentThread();

                // adding the shutdown hook
                Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                    Logger.info("Shutdown detected, calling consumer.wakeup()...");
                    consumer.wakeup();

                    // join the main thread to allow the execution of the code in the main thread
                    try {
                        mainThread.join();
                    } catch (InterruptedException e) {
                        Logger.error(e);
                    }
                }));

                consumer.subscribe(Collections.singleton(Settings.getKafka().getReadTopic()));
                Logger.info("Consumer subscribed to topic: {}", Settings.getKafka().getReadTopic());
                // Reset reconnect delay on successful subscription
                reconnectDelay = DEFAULT_RECONNECT_DELAY_MS;

                while (true) {
                    Logger.debug("Polling Kafka topic");
                    ConsumerRecords<String, String> records = consumer.poll(
                            Duration.ofMillis(Settings.getKafka().getPollDuration()));

                    if (records.isEmpty()) {
                        // There is nothing to process, so no server is checked
                        continue;
                    }

                    // There is data to process: wait until the openEHR server and both FHIR
                    // servers are available, then continue with this batch
                    awaitServersIfEnabled(serverCheck);

                    Logger.info("Processing {} record(s)", records.count());
                    for (ConsumerRecord<String, String> record : records) {
                        Logger.debug("Processing record.");
                        boolean processed = false;
                        while (!processed) {
                            try {
                                Map<String, Object> entries = mapper.readValue(record.value(),
                                        new TypeReference<LinkedHashMap<String, Object>>() {
                                        });
                                Map<String, Object> map = new LinkedHashMap<>();
                                Map<String, Object> cache = new LinkedHashMap<>();
                                map.put("datalake_id", entries.get("datalake_id"));
                                walkTree(entries.entrySet(), 1, "", map, cache);
                                processed = true;
                            } catch (ProcessingException e) {
                                // A live check tells apart a server problem (wait and retry)
                                // from a problem with the record itself (error topic).
                                if (serverCheck.isEnabled() && !ServerAvailability.checkAll()) {
                                    awaitServersIfEnabled(serverCheck);
                                } else {
                                    Logger.error("ProcessingException occurred, writing to error topic!", e);
                                    sendToErrorTopic(producer, record.value());
                                    processed = true;
                                }
                            } catch (Exception e) {
                                Logger.error(
                                        "Unexpected error processing record, "
                                                + "wrapping as ProcessingException, writing to error topic!",
                                        e);
                                sendToErrorTopic(producer, record.value());
                                processed = true;
                            }
                        }
                        SPEED.put(UUID.randomUUID().toString(), "success");
                    }
                    try {
                        consumer.commitSync();
                    } catch (CommitFailedException e) {
                        Logger.warn(
                                "CommitFailedException: consumer got kicked out of consumer "
                                        + "group. Breaking inner loop to re-subscribe.");
                        break; // Break inner loop to allow consumer group rebalance
                    }
                }
            } catch (WakeupException e) {
                Logger.info("Caught WakeupException (shutdown requested). Exiting.");
                break; // Shutdown was requested, exit the outer loop
            } catch (Exception e) {
                Logger.error(
                        "Unexpected exception in consumer loop, "
                                + "restarting consumer in {}ms...",
                        reconnectDelay, e);
                try {
                    TimeUnit.MILLISECONDS.sleep(reconnectDelay);
                } catch (InterruptedException ie) {
                    Logger.warn("Interrupted while waiting to reconnect");
                }
                // Exponential backoff, max MAX_RECONNECT_DELAY_MS
                reconnectDelay = Math.min(reconnectDelay * 2, MAX_RECONNECT_DELAY_MS);
            }
        }
    }

    @SuppressWarnings({ "IllegalCatch", "NestedTryDepth" })
    private static void sendToErrorTopic(KafkaProducer<String, String> producer, String recordValue) {
        try {
            producer.send(new ProducerRecord<>(Settings.getKafka().getErrorTopic(), recordValue));
            producer.flush();
        } catch (Exception pe) {
            Logger.error("Failed to send record to error topic", pe);
        }
    }

    private static void precompileGroovyScript(Mapping m) {
        if (Settings.getDev()) {
            return;
        }
        File groovyFile = new File("scripts", m.getTemplateId() + ".groovy");
        if (!groovyFile.exists()) {
            return;
        }
        if (groovyClassLoader == null) {
            groovyClassLoader = new GroovyClassLoader();
        }
        try {
            Class<? extends Script> scriptClass = groovyClassLoader.parseClass(groovyFile);
            GROOVY_SCRIPTS.put(m.getTemplateId(), scriptClass);
            Logger.info("Pre-compiled Groovy script for template: {}", m.getTemplateId());
        } catch (IOException e) {
            Logger.error("Failed to pre-compile Groovy script for template {}: {}", m.getTemplateId(), e);
        }
    }

    private static void initializeAttribute(Mapping m, ObjectMapper mapper) {
        if (m.getTemplateId() != null) {
            OPERATIONALTEMPLATE template = null;
            if (openEhrClient != null) {
                Optional<OPERATIONALTEMPLATE> oTemplate = openEhrClient.templateEndpoint()
                        .findTemplate(m.getTemplateId());
                template = oTemplate.orElse(null);
            }
            if (template == null) {
                try {
                    template = OPERATIONALTEMPLATE.Factory
                            .parse(new File(new File("templates"), m.getTemplateId() + ".opt"));
                } catch (XmlException | IOException e) {
                    throw new RuntimeException(e);
                }
            }

            XmlOptions opts = new XmlOptions();
            opts.setSaveSyntheticDocumentElement(new QName("http://schemas.openehr.org/v1", "template"));
            PARSERS.put(m.getTemplateId(), new EHRParser(template.xmlText(opts)));

            precompileGroovyScript(m);
        }

        if (m.getSource() == null) {
            return;
        }
        if (Settings.getCxxmdr() != null) {
            CxxItemSet is = CxxMdrItemSet.get(Settings.getCxxmdr(), m.getTarget());
            is.getItems().forEach(it -> {
                if (!FHIR_ATTRIBUTES.containsKey(m.getTarget())) {
                    FHIR_ATTRIBUTES.put(m.getTarget(), new HashMap<>());
                }
                FHIR_ATTRIBUTES.getOrDefault(m.getTarget(), new HashMap<>()).put(it.getId(),
                        CxxMdrAttributes.getAttributes(Settings.getCxxmdr(), m.getTarget(), "fhir", it.getId()));

                if (!OPENEHR_ATTRIBUTES.containsKey(m.getTemplateId())) {
                    OPENEHR_ATTRIBUTES.put(m.getTemplateId(), new HashMap<>());
                }
                ((Map<String, Object>) OPENEHR_ATTRIBUTES.getOrDefault(m.getTemplateId(), new HashMap<>())).put(
                        it.getId(),
                        CxxMdrAttributes.getAttributes(Settings.getCxxmdr(), m.getTarget(), "openehr", it.getId()));
            });
            openehrDatatypes.put(m.getTemplateId(),
                    Utils.formatMap((Map<String, Object>) OPENEHR_ATTRIBUTES.get(m.getTemplateId())));
            AQLS.put(m.getTemplateId(),
                    CxxMdrAttributes.getProfileAttributes(Settings.getCxxmdr(), m.getTarget(), "openehr"));
        } else {
            File aqlFile = new File("scripts/aqls.json");
            File datatypesFile = new File("scripts/" + m.getTemplateId() + ".json");
            if (aqlFile.exists()) {
                try {
                    AQLS.putAll(mapper.readValue(aqlFile, new TypeReference<Map<String, MappingAttributes>>() {
                    }));
                } catch (IOException e) {
                    Logger.error(e);
                }
            }
            if (datatypesFile.exists()) {
                try {
                    Map<String, MappingAttributes> oemap = mapper.readValue(datatypesFile,
                            new TypeReference<Map<String, MappingAttributes>>() {
                            });
                    Map<String, Object> tmpMap = new HashMap<>();
                    tmpMap.put(m.getTemplateId(), oemap);
                    openehrDatatypes.put(m.getTemplateId(),
                            Utils.formatMap((Map<String, Object>) tmpMap.get(m.getTemplateId())));
                } catch (IOException e) {
                    Logger.error(e);
                }
            }
        }
    }

    @SuppressWarnings({ "IllegalCatch" })
    public static Object localMap(Set<Entry<String, Object>> xmlSet, String templateId, String path,
            Map<String, Object> cache) {
        if (Settings.getDev()) {
            Binding b = new Binding();
            b.setVariable("xmlSet", xmlSet);
            b.setVariable("path", path);
            b.setVariable("fhirClient", fc);
            b.setVariable("fhirResolver", fr);
            b.setVariable("openEhrClient", openEhrClient);
            b.setVariable("utils", um);
            b.setVariable("cache", cache);
            return Mapper.javaMap(xmlSet, path, fc, fr, openEhrClient, um, cache);
        } else {
            // Use pre-compiled script instance
            Class<? extends Script> scriptClass = GROOVY_SCRIPTS.get(templateId);
            if (scriptClass != null) {
                try {
                    Script script = scriptClass.getDeclaredConstructor().newInstance();
                    Binding b = new Binding();
                    b.setVariable("xmlSet", xmlSet);
                    b.setVariable("path", path);
                    b.setVariable("fhirClient", fc);
                    b.setVariable("fhirResolver", fr);
                    b.setVariable("openEhrClient", openEhrClient);
                    b.setVariable("utils", um);
                    b.setVariable("cache", cache);
                    script.setBinding(b);
                    return script.run();
                } catch (Exception e) {
                    markFhirServerOnConnectionFailure(e);
                    throw new ProcessingException(e);
                }
            }
        }

        return new HashMap<>();
    }

    /**
     * Wait until the openEHR server and both FHIR servers are available before processing
     * continues. If the availability checks are switched off, a fixed pause is used instead so
     * that a failing operation is simply retried.
     *
     * @param serverCheck the availability check settings
     */
    private static void awaitServersIfEnabled(ServerCheckSettings serverCheck) {
        if (serverCheck.isEnabled()) {
            ServerAvailability.awaitServers(serverCheck.getIntervalMs(), serverCheck.getTimeoutMs());
        } else {
            try {
                TimeUnit.MILLISECONDS.sleep(serverCheck.getIntervalMs());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * Mark the FHIR Server (data) as unavailable if the given exception was caused by a FHIR
     * connection failure.
     *
     * @param exception the exception thrown while executing a mapping script
     */
    private static void markFhirServerOnConnectionFailure(Exception exception) {
        if (isFhirConnectionFailure(exception)) {
            ServerAvailability.markFhirServerUnavailable(
                    "connection error during script execution: " + exception.getMessage());
        }
    }

    /**
     * Check whether an exception was caused by a connection problem of a FHIR server.
     * Connection errors of the FHIR Terminology Server are handled inside FhirResolver and
     * never reach this point, so a FHIR connection error here always comes from the FHIR
     * Server (fhirClient) that is handed to the mapping scripts.
     *
     * @param throwable the exception thrown while executing a mapping script
     * @return true if the exception was caused by a FHIR connection failure
     */
    private static boolean isFhirConnectionFailure(Throwable throwable) {
        Throwable cause = throwable;
        for (int depth = 0; cause != null && depth < MAX_CAUSE_DEPTH; depth++) {
            if (cause instanceof FhirClientConnectionException) {
                return true;
            }
            cause = cause.getCause();
        }
        return false;
    }

    @SuppressWarnings({ "unchecked" })
    public static void walkTree(Set<Entry<String, Object>> xmlSet, int depth, String path,
            Map<String, Object> resMap, Map<String, Object> cache) {
        if (depth > Settings.getDepthLimit()) {
            return;
        }

        Map<String, Object> theMap = resMap;

        if (Settings.getMapping().containsKey(path) && Settings.getMapping().get(path) != null
                && !Settings.getMapping().get(path).isEmpty()) {

            for (Mapping m : Settings.getMapping().get(path)) {

                if (m.getSource() == null) {
                    continue;
                }

                boolean split = m.getSplit();
                boolean global = m.getGlobal();
                boolean update = m.isUpdate();

                List<Object> mappedList = switch (localMap(xmlSet, m.getTemplateId(), path, cache)) {
                    case List l -> l;
                    case Map ml -> List.of(ml);
                    case null -> new ArrayList<>();
                    default -> new ArrayList<>();
                };

                for (Object mappedEntry : mappedList) {
                    Map<String, Object> mapped = (Map<String, Object>) mappedEntry;

                    if (Settings.getCxxmdr() != null) {
                        mapped.putAll(convertMdr(xmlSet, m));
                    }
                    mapped.values().removeIf(Objects::isNull);
                    Utils.listConv(mapped);
                    if (Settings.getCxxmdr() != null) {
                        mapped.entrySet().forEach(e -> FhirUtils.queryFhirTs(FHIR_ATTRIBUTES, m, e, fr));
                    }
                    mapped.values().removeIf(Objects::isNull);
                    Map<String, Object> result = Utils.formatMap(mapped);

                    boolean done = ((List<Boolean>) result.getOrDefault("done", List.of(true))).get(0);

                    if (global || !done) {
                        Generator.deepMergeNoReplace(resMap, result);
                        theMap = resMap;
                    } else {
                        Generator.deepMergeNoReplace(result, resMap);
                        theMap = result;
                    }

                    if (update && result.containsKey("delete")
                            && Boolean.TRUE.equals(((List<Boolean>) result.get("delete")).getFirst())) {
                        Logger.info("Found DELETE entry, trying to delete composition...");
                        String systemId = result.containsKey("systemId")
                                ? ((List<String>) result.get("systemId")).getFirst()
                                : Settings.getSystemId();
                        OpenEhrUtils.deleteOpenEhrComposition(openEhrClient, AQLS, m.getTemplateId(),
                                ((List<String>) result.get("identifier")).getFirst(), systemId);
                        return;
                    }

                    if (split && done) {
                        Logger.info("Building composition.");
                        buildOpenEhrComposition(m.getTemplateId(), theMap);
                    }
                }

            }

        }

        for (Entry<String, Object> entry : xmlSet) {
            String newPath = path + "/" + entry.getKey();
            int newDepth = depth + 1;

            if (entry.getValue() == null) {
                continue;
            }

            switch (entry.getValue()) {
                case @SuppressWarnings("rawtypes") Map h -> {
                    if (Settings.getMapping().containsKey(newPath)
                            && Settings.getMapping().getOrDefault(newPath, new ArrayList<>()).size() == 1
                            && Settings.getMapping().get(newPath).get(0).isList()) {
                        Map<String, Object> tmpList = new HashMap<>();
                        tmpList.put("list", List.of(h));
                        walkTree(tmpList.entrySet(), newDepth, newPath, theMap, cache);
                    } else {
                        walkTree(h.entrySet(), newDepth, newPath, theMap, cache);
                    }
                }
                case @SuppressWarnings("rawtypes") List a -> {
                    if (Settings.getMapping().containsKey(newPath) && Settings.getMapping().get(newPath).size() == 1
                            && Settings.getMapping().get(newPath).get(0).isList()) {
                        Map<String, Object> tmpList = new HashMap<>();
                        tmpList.put("list", a);
                        walkTree(tmpList.entrySet(), newDepth, newPath, theMap, cache);
                    } else {
                        for (Object b : a) {
                            if (b instanceof Map) {
                                walkTree(((Map<String, Object>) b).entrySet(), newDepth, newPath, theMap, cache);
                            }
                        }
                    }
                }
                default -> {
                }
            }
        }

    }

    private static Map<String, Object> convertMdr(Set<Entry<String, Object>> xmlSet, Mapping m)
            throws ProcessingException {
        RelationConvert conv = new RelationConvert();
        conv.setSourceProfileCode(m.getSource());
        conv.setTargetProfileCode(m.getTarget());
        conv.setSourceProfileVersion(m.getSourceVersion());
        conv.setTargetProfileVersion(m.getTargetVersion());
        conv.setValues((Map<String, Object>) xmlSet.stream()
                .collect(HashMap<String, Object>::new, (m1, v) -> m1.put(v.getKey(), v.getValue()), HashMap::putAll));
        try {
            return CxxMdrConvert.convert(Settings.getCxxmdr(), conv).getValues();
        } catch (JsonProcessingException e) {
            Logger.error(e);
            throw new ProcessingException(e);
        }
    }

    @SuppressWarnings({ "unchecked", "MagicNumber" })
    private static void buildOpenEhrComposition(String templateId, Map<String, Object> data)
            throws ProcessingException {
        String ehr;
        Composition composition;

        try {
            // Write JSON to file
            composition = PARSERS.get(templateId).build(data,
                    (Map<String, Object>) openehrDatatypes.getOrDefault(templateId, new HashMap<>()));

        } catch (XPathExpressionException | IOException e) {
            Logger.error(e);
            throw new ProcessingException(e);
        }

        if (!data.containsKey("ehr_id")) {
            Logger.error("Found no ehr_id in the mapped object!");
            throw new ProcessingException();
        }

        if (Settings.getKafka().getUrl() == null || Settings.getKafka().getUrl().isEmpty()) {
            Logger.debug("Kafka URL is not set, writing compositon to file.");
            Logger.debug("Finished JSON-Generation. Generating String.");
            try {
                BufferedWriter writer = new BufferedWriter(
                        new FileWriter("fileOutput/" + i++ + "_"
                                + ((List<String>) data.get("ehr_id")).getFirst() + ".json"));
                ehr = JacksonUtil.getObjectMapper().writeValueAsString(composition);
                writer.write(ehr);
                writer.close();

            } catch (IOException e) {
                throw new ProcessingException(e);
            }
        }

        String ehrIdString = ((List<String>) data.get("ehr_id")).getFirst();
        String namespace = data.containsKey("namespace") ? ((List<String>) data.get("namespace")).getFirst()
                : Settings.getNamespace();

        UUID ehrId = null;
        do {
            try {
                QueryResponseData ehrIds = openEhrClient.aqlEndpoint().executeRaw(Query.buildNativeQuery(
                        "SELECT e/ehr_id/value as EHR_ID"
                                + " FROM EHR e WHERE e/ehr_status/subject/external_ref/id/value = '"
                                + ehrIdString + "' AND e/ehr_status/subject/external_ref/namespace = '"
                                + namespace + "'"));
                if (ehrIds.getRows() == null || ehrIds.getRows().isEmpty()) {
                    EhrStatus es = new EhrStatus();
                    es.setArchetypeNodeId("openEHR-EHR-EHR_STATUS.generic.v1");
                    es.setName(new DvText("EHR status"));
                    es.setQueryable(true);
                    es.setModifiable(true);
                    es.setSubject(new PartySelf(new PartyRef(
                            new HierObjectId(ehrIdString), namespace, "PERSON")));
                    ehrId = openEhrClient.ehrEndpoint().createEhr(es);
                } else if (ehrIds.getRows().size() == 1) {
                    ehrId = UUID.fromString((String) ehrIds.getRows().getFirst().getFirst());
                } else {
                    Logger.error("Found more than one EHR for ehr_id {}!", ehrIdString);
                    throw new ProcessingException();
                }
            } catch (WrongStatusCodeException e) {
                ServerAvailability.markOpenEhrUnavailable("EHR creation failed: " + e.getMessage());
                Logger.warn("Unable to create EHR, waiting until all servers are available again. Error was: {}",
                        e.getMessage());
                awaitServersIfEnabled(Settings.getServerCheck());
            }
        } while (ehrId == null);

        String systemId = composition.getFeederAudit().getOriginatingSystemAudit().getSystemId();

        Map<String, Object> oviMap = OpenEhrUtils.getVersionUid(openEhrClient, AQLS, templateId,
                ((List<String>) data.get("identifier")).getFirst(), systemId);
        ObjectVersionId ovi = (ObjectVersionId) oviMap.get("ovi");
        if (oviMap.containsKey("ehr_id")) {
            ehrId = (UUID) oviMap.get("ehr_id");
        }
        if (ovi != null) {
            composition.setUid(ovi);
        }
        try {
            openEhrClient.compositionEndpoint(ehrId).mergeRaw(composition);
        } catch (WrongStatusCodeException e) {
            ServerAvailability.markOpenEhrUnavailable("composition upload failed: " + e.getMessage());
            String comp = "";
            try {
                JacksonUtil.getObjectMapper().writeValueAsString(composition);
            } catch (JsonProcessingException e2) {

            }
            Logger.error("Error on composition upload", comp, e);
            throw new ProcessingException(e + ";;;" + comp);
        }

    }

}
