package com.mlfe.pipeline.model;

import java.io.Serializable;

public class FeatureMessage implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String entityId;
    private final String featureName;
    private final Object featureValue;
    private final String computedAt;

    public FeatureMessage(String entityId, String featureName, Object featureValue, String computedAt) {
        this.entityId = entityId;
        this.featureName = featureName;
        this.featureValue = featureValue;
        this.computedAt = computedAt;
    }

    public String getEntityId() {
        return entityId;
    }

    public String getFeatureName() {
        return featureName;
    }

    public Object getFeatureValue() {
        return featureValue;
    }

    public String getComputedAt() {
        return computedAt;
    }

    public String featureStoreKey() {
        return entityId + ":" + featureName;
    }
}
