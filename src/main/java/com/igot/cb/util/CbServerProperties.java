package com.igot.cb.util;

import lombok.Getter;
import lombok.Setter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;


@Component
@Getter
@Setter
public class CbServerProperties {
  @Value("${recent.searches.limit}")
  private Integer recentSearchesLimit;

  @Value("${kafka.topic.telemetry.raw:}")
  private String telemetryRawTopic;

  @Value("${telemetry.env:search}")
  private String telemetryEnv;

  @Value("${telemetry.default.channel:}")
  private String telemetryDefaultChannel;

  @Value("${telemetry.pdata.id:dev.cb.search.service}")
  private String telemetryPdataId;

  @Value("${telemetry.pdata.pid:cb-search-service}")
  private String telemetryPdataPid;

  @Value("${telemetry.pdata.ver:1.0}")
  private String telemetryPdataVer;
}
