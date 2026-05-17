package com.mlfe.pipeline.model;

import java.io.Serializable;

public class EnrichedEvent implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String userId;
    private final String contentId;
    private final String eventType;
    private final int dwellTimeMs;
    private final long eventTimeMillis;
    private final String category;

    public EnrichedEvent(
            String userId,
            String contentId,
            String eventType,
            int dwellTimeMs,
            long eventTimeMillis,
            String category) {
        this.userId = userId;
        this.contentId = contentId;
        this.eventType = eventType;
        this.dwellTimeMs = dwellTimeMs;
        this.eventTimeMillis = eventTimeMillis;
        this.category = category;
    }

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

    public long getEventTimeMillis() {
        return eventTimeMillis;
    }

    public String getCategory() {
        return category;
    }
}
