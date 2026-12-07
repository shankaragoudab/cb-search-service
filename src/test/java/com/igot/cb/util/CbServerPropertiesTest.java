package com.igot.cb.util;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class CbServerPropertiesTest {

    @Test
    void testGetterAndSetter() {
        CbServerProperties properties = new CbServerProperties();

        // Test setter
        properties.setRecentSearchesLimit(10);

        // Test getter
        assertEquals(10, properties.getRecentSearchesLimit());
    }

    @Test
    void testTelemetryGettersAndSetters() {
        CbServerProperties properties = new CbServerProperties();

        properties.setTelemetryRawTopic("dev.telemetry.raw");
        properties.setTelemetryEnv("search");
        properties.setTelemetryDefaultChannel("channel");
        properties.setTelemetryPdataId("dev.cb.search.service");
        properties.setTelemetryPdataPid("cb-search-service");
        properties.setTelemetryPdataVer("1.0");

        assertEquals("dev.telemetry.raw", properties.getTelemetryRawTopic());
        assertEquals("search", properties.getTelemetryEnv());
        assertEquals("channel", properties.getTelemetryDefaultChannel());
        assertEquals("dev.cb.search.service", properties.getTelemetryPdataId());
        assertEquals("cb-search-service", properties.getTelemetryPdataPid());
        assertEquals("1.0", properties.getTelemetryPdataVer());
    }
}
