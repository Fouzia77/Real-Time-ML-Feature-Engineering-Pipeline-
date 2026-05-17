package com.mlfe.pipeline.model;

import java.io.Serializable;

public class MetricMessage implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String metric;
    private final long value;
    private final String observedAt;

    public MetricMessage(String metric, long value, String observedAt) {
        this.metric = metric;
        this.value = value;
        this.observedAt = observedAt;
    }

    public String getMetric() {
        return metric;
    }

    public long getValue() {
        return value;
    }

    public String getObservedAt() {
        return observedAt;
    }
}
