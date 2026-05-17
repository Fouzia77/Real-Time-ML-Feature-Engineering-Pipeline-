package com.mlfe.pipeline.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.io.Serializable;
import java.time.Instant;

@JsonIgnoreProperties(ignoreUnknown = true)
public class UserEvent implements Serializable {
    private static final long serialVersionUID = 1L;

    @JsonProperty("user_id")
    private String userId;

    @JsonProperty("content_id")
    private String contentId;

    @JsonProperty("event_type")
    private String eventType;

    @JsonProperty("dwell_time_ms")
    private int dwellTimeMs;

    @JsonProperty("timestamp")
    private String timestamp;

    public UserEvent() {}

    public String getUserId() {
        return userId;
    }

    public String getContentId() {
        return contentId;
    }

    public String getEventType() {
        return eventType;
    }

    public int getDwellTimeMs() {
        return dwellTimeMs;
    }

    public String getTimestamp() {
        return timestamp;
    }

    public long getEventTimeMillis() {
        return Instant.parse(timestamp).toEpochMilli();
    }
}
