package com.igot.cb.search.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.igot.cb.kafka.Producer;
import com.igot.cb.util.CbServerProperties;
import com.igot.cb.util.Constants;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Builds Sunbird V3 telemetry events and pushes them to the telemetry raw topic.
 */
@Service
@Slf4j
public class TelemetryServiceImpl implements TelemetryService {

    private static final String SEARCH_EID = "SEARCH";
    private static final String EVENT_VERSION = "3.0";
    private static final String ACTOR_TYPE_USER = "User";
    private static final String TYPE_ALL = "all";

    private final Producer producer;
    private final CbServerProperties cbServerProperties;

    public TelemetryServiceImpl(Producer producer, CbServerProperties cbServerProperties) {
        this.producer = producer;
        this.cbServerProperties = cbServerProperties;
    }

    /**
     * Pushes a SEARCH event for a saved search. A recent-search save runs no search, so size is 0
     * and topn and filters are empty. Telemetry failures are logged and never affect the API response.
     */
    @Override
    public void pushSearchEvent(String userId, String query, Set<String> categories, JsonNode cdata, String channel) {
        try {
            if (StringUtils.isBlank(cbServerProperties.getTelemetryRawTopic())) {
                return;
            }
            producer.push(cbServerProperties.getTelemetryRawTopic(),
                    buildSearchEvent(userId, query, categories, cdata, channel));
        } catch (Exception e) {
            log.error("TelemetryServiceImpl::pushSearchEvent: failed to push search telemetry", e);
        }
    }

    Map<String, Object> buildSearchEvent(String userId, String query, Set<String> categories, JsonNode cdataNode,
                                         String channel) {
        long ets = System.currentTimeMillis();
        Map<String, Object> actor = new HashMap<>();
        actor.put(Constants.ID, userId);
        actor.put(Constants.TYPE, ACTOR_TYPE_USER);

        Map<String, Object> pdata = new HashMap<>();
        pdata.put(Constants.ID, cbServerProperties.getTelemetryPdataId());
        pdata.put("pid", cbServerProperties.getTelemetryPdataPid());
        pdata.put("ver", cbServerProperties.getTelemetryPdataVer());

        Map<String, Object> context = new HashMap<>();
        context.put("channel", StringUtils.isNotBlank(channel) ? channel : cbServerProperties.getTelemetryDefaultChannel());
        context.put("pdata", pdata);
        context.put("env", cbServerProperties.getTelemetryEnv());
        List<Map<String, Object>> cdata = getCdata(cdataNode);
        if (!cdata.isEmpty()) {
            context.put("cdata", cdata);
        }

        Map<String, Object> edata = new HashMap<>();
        edata.put(Constants.TYPE, categories.size() == 1 ? categories.iterator().next() : TYPE_ALL);
        edata.put("query", query);
        edata.put("filters", new HashMap<>());
        edata.put("sort", new HashMap<>());
        edata.put("size", 0);
        edata.put("topn", new ArrayList<>());

        Map<String, Object> event = new HashMap<>();
        event.put("eid", SEARCH_EID);
        event.put("ets", ets);
        event.put("ver", EVENT_VERSION);
        event.put("mid", "SEARCH." + ets + "." + UUID.randomUUID());
        event.put("actor", actor);
        event.put("context", context);
        event.put("edata", edata);
        event.put("syncts", ets);
        return event;
    }

    // Accepts cdata as a single {id, type} object or a list of them; entries without both id and type are dropped.
    static List<Map<String, Object>> getCdata(JsonNode cdataNode) {
        List<JsonNode> entries = new ArrayList<>();
        if (cdataNode != null && cdataNode.isArray()) {
            cdataNode.forEach(entries::add);
        } else if (cdataNode != null && cdataNode.isObject()) {
            entries.add(cdataNode);
        }
        List<Map<String, Object>> cdata = new ArrayList<>();
        for (JsonNode entry : entries) {
            JsonNode id = entry.path(Constants.ID);
            JsonNode type = entry.path(Constants.TYPE);
            if (id.isTextual() && type.isTextual() && StringUtils.isNotBlank(id.asText())
                    && StringUtils.isNotBlank(type.asText())) {
                Map<String, Object> item = new HashMap<>();
                item.put(Constants.ID, id.asText());
                item.put(Constants.TYPE, type.asText());
                cdata.add(item);
            }
        }
        return cdata;
    }
}
