package com.igot.cb.search.service;

import com.fasterxml.jackson.databind.JsonNode;

import java.util.Set;

public interface TelemetryService {

    void pushSearchEvent(String userId, String query, Set<String> categories, JsonNode cdata, String channel);
}
