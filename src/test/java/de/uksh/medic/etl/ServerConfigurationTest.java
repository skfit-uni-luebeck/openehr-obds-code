package de.uksh.medic.etl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import de.uksh.medic.etl.ServerAvailability.ServerKind;
import de.uksh.medic.etl.jobs.FhirResolver;
import de.uksh.medic.etl.settings.ConfigurationLoader;
import de.uksh.medic.etl.settings.Settings;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests that the two optional FHIR servers are only monitored when their URL is set in
 * the settings. A settings key that is missing or empty means: not configured, never
 * probed and never able to block processing.
 */
class ServerConfigurationTest {

    private static final String FHIR_SERVER_URL = "https://fhir.example.org/fhir/";
    private static final String TS_URL = "https://ontoserver.example.org/fhir/";
    /** Settings without any server URL, used to reset the static settings. */
    private static final String NO_SERVERS = "mode: json\n";
    private static final int CHECK_INTERVAL_MS = 10;
    private static final int NO_WARNING_MS = 0;

    /**
     * Start and finish every test without any configured server.
     */
    @BeforeEach
    void setUp() {
        ServerAvailability.reset();
        load(NO_SERVERS);
    }

    /**
     * Restore the neutral settings so that other tests cannot see these values.
     */
    @AfterEach
    void tearDown() {
        load(NO_SERVERS);
    }

    @Test
    void aMissingUrlIsNotConfigured() {
        assertFalse(ServerAvailability.isConfigured(ServerKind.FHIR_SERVER));
        assertFalse(ServerAvailability.isConfigured(ServerKind.FHIR_TERMINOLOGY_SERVER));
        assertFalse(ServerAvailability.isConfigured(ServerKind.OPENEHR_SERVER));
    }

    @Test
    void anEmptyUrlIsNotConfigured() {
        load("fhirServerUrl: \"\"\nfhirTsUrl: \"   \"\n");

        assertFalse(ServerAvailability.isConfigured(ServerKind.FHIR_SERVER));
        assertFalse(ServerAvailability.isConfigured(ServerKind.FHIR_TERMINOLOGY_SERVER));
    }

    @Test
    void aSetUrlIsConfigured() {
        load("fhirServerUrl: " + FHIR_SERVER_URL + "\nfhirTsUrl: " + TS_URL + "\n");

        assertTrue(ServerAvailability.isConfigured(ServerKind.FHIR_SERVER));
        assertTrue(ServerAvailability.isConfigured(ServerKind.FHIR_TERMINOLOGY_SERVER));
    }

    @Test
    void onlyTheTerminologyServerIsConfigured() {
        load("fhirTsUrl: " + TS_URL + "\n");

        assertTrue(ServerAvailability.isConfigured(ServerKind.FHIR_TERMINOLOGY_SERVER));
        assertFalse(ServerAvailability.isConfigured(ServerKind.FHIR_SERVER));
    }

    @Test
    void withoutAnyServerUrlNothingIsMonitored() {
        ServerAvailability.init(null, null, null);

        ServerAvailability.awaitServers(CHECK_INTERVAL_MS, NO_WARNING_MS);

        assertTrue(ServerAvailability.allAvailable());
        assertEquals("none", ServerAvailability.describeUnavailable());
        assertTrue(ServerAvailability.isFhirServerAvailable());
        assertTrue(ServerAvailability.isFhirTsAvailable());
    }

    @Test
    void noTerminologyClientIsCreatedWithoutAUrl() {
        load("fhirTsUrl:\n" + "cacheSize: 10\n");

        new FhirResolver();

        assertNull(FhirResolver.getTerminologyClient());
    }

    private static void load(String yaml) {
        new ConfigurationLoader().loadConfiguration(
                new ByteArrayInputStream(yaml.getBytes(StandardCharsets.UTF_8)), Settings.class);
    }
}
