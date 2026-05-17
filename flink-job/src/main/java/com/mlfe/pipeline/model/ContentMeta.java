package com.mlfe.pipeline.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.io.Serializable;

@JsonIgnoreProperties(ignoreUnknown = true)
public class ContentMeta implements Serializable {
    private static final long serialVersionUID = 1L;

    @JsonProperty("content_id")
    private String contentId;

    @JsonProperty("category")
    private String category;

    @JsonProperty("creator_id")
    private String creatorId;

    @JsonProperty("publish_timestamp")
    private String publishTimestamp;

    public ContentMeta() {}

    public String getContentId() {
        return contentId;
    }

    public String getCategory() {
        return category;
    }

    public String getCreatorId() {
        return creatorId;
    }

    public String getPublishTimestamp() {
        return publishTimestamp;
    }
}
