package com.igot.cb.search.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.igot.cb.kafka.Producer;
import com.igot.cb.util.CbServerProperties;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class TelemetryServiceImplTest {

    @Mock
    private Producer producer;

    @Mock
    private CbServerProperties cbServerProperties;

    private TelemetryServiceImpl telemetryService;

    private final ObjectMapper mapper = new ObjectMapper();

    @BeforeEach
    void setUp() {
        telemetryService = new TelemetryServiceImpl(producer, cbServerProperties);
        lenient().when(cbServerProperties.getTelemetryRawTopic()).thenReturn("dev.telemetry.raw");
        lenient().when(cbServerProperties.getTelemetryEnv()).thenReturn("search");
        lenient().when(cbServerProperties.getTelemetryDefaultChannel()).thenReturn("default-channel");
        lenient().when(cbServerProperties.getTelemetryPdataId()).thenReturn("dev.cb.search.service");
        lenient().when(cbServerProperties.getTelemetryPdataPid()).thenReturn("cb-search-service");
        lenient().when(cbServerProperties.getTelemetryPdataVer()).thenReturn("1.0");
    }

    @Test
    @SuppressWarnings("unchecked")
    void pushSearchEventSendsSearchEventWithCdataInContext() throws Exception {
        JsonNode cdata = mapper.readTree("{\"id\":\"session-1\",\"type\":\"global-search\"}");

        telemetryService.pushSearchEvent("user-1", "ai basics", Set.of("external"), cdata, "org-1");

        ArgumentCaptor<Object> eventCaptor = ArgumentCaptor.forClass(Object.class);
        verify(producer).push(eq("dev.telemetry.raw"), eventCaptor.capture());
        Map<String, Object> event = (Map<String, Object>) eventCaptor.getValue();
        assertEquals("SEARCH", event.get("eid"));
        assertEquals("3.0", event.get("ver"));
        assertEquals(Map.of("id", "user-1", "type", "User"), event.get("actor"));

        Map<String, Object> context = (Map<String, Object>) event.get("context");
        assertEquals("org-1", context.get("channel"));
        assertEquals("search", context.get("env"));
        assertEquals(Map.of("id", "dev.cb.search.service", "pid", "cb-search-service", "ver", "1.0"), context.get("pdata"));
        assertEquals(List.of(Map.of("id", "session-1", "type", "global-search")), context.get("cdata"));
        assertFalse(event.containsKey("cdata"));

        Map<String, Object> edata = (Map<String, Object>) event.get("edata");
        assertEquals("external", edata.get("type"));
        assertEquals("ai basics", edata.get("query"));
        assertEquals(Map.of(), edata.get("filters"));
        assertEquals(Map.of(), edata.get("sort"));
        assertEquals(0, edata.get("size"));
        assertEquals(List.of(), edata.get("topn"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void pushSearchEventUsesDefaultChannelAndAllTypeForSeveralCategories() {
        telemetryService.pushSearchEvent("user-1", "ai", new LinkedHashSet<>(List.of("course", "external")), null, null);

        ArgumentCaptor<Object> eventCaptor = ArgumentCaptor.forClass(Object.class);
        verify(producer).push(eq("dev.telemetry.raw"), eventCaptor.capture());
        Map<String, Object> event = (Map<String, Object>) eventCaptor.getValue();
        Map<String, Object> context = (Map<String, Object>) event.get("context");
        assertEquals("default-channel", context.get("channel"));
        assertFalse(context.containsKey("cdata"));
        assertEquals("all", ((Map<String, Object>) event.get("edata")).get("type"));
    }

    @Test
    void pushSearchEventSkipsWhenTopicIsNotConfigured() {
        when(cbServerProperties.getTelemetryRawTopic()).thenReturn("");

        telemetryService.pushSearchEvent("user-1", "ai", Set.of("course"), null, "org-1");

        verify(producer, never()).push(anyString(), any());
    }

    @Test
    void pushSearchEventNeverThrows() {
        doThrow(new RuntimeException("kafka down")).when(producer).push(anyString(), any());

        telemetryService.pushSearchEvent("user-1", "ai", Set.of("course"), null, "org-1");

        verify(producer).push(anyString(), any());
    }

    @Test
    void getCdataAcceptsObjectOrListAndDropsInvalidEntries() throws Exception {
        Map<String, Object> valid = Map.of("id", "session-1", "type", "global-search");
        assertEquals(List.of(valid), TelemetryServiceImpl.getCdata(mapper.readTree("{\"id\":\"session-1\",\"type\":\"global-search\"}")));
        assertEquals(List.of(valid), TelemetryServiceImpl.getCdata(mapper.readTree(
            "[{\"id\":\"session-1\",\"type\":\"global-search\"},{\"id\":\"\",\"type\":\"global-search\"},"
                + "{\"id\":\"session-2\"},{\"id\":1,\"type\":\"global-search\"},\"invalid\"]")));
        assertTrue(TelemetryServiceImpl.getCdata(null).isEmpty());
        assertTrue(TelemetryServiceImpl.getCdata(mapper.readTree("\"invalid\"")).isEmpty());
    }
}
