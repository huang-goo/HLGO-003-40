/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.lifecycle;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

public class AnomalyEvent implements Serializable {

    private static final long serialVersionUID = 1L;

    private String eventId;

    private String metricKey;

    private AnomalyLifecycleState state;

    private double anomalyScore;

    private double anomalyThreshold;

    private long firstDetectedTime;

    private long lastObservedTime;

    private long lastStateChangeTime;

    private long recoveredTime;

    private int observationCount;

    private int consecutiveNormalCount;

    private String parentEventId;

    private List<String> recurrenceEventIds;

    private String interventionSource;

    private String interventionReason;

    private long lastInterventionTime;

    private int version;

    public AnomalyEvent() {
        this.recurrenceEventIds = new ArrayList<>();
        this.version = 0;
    }

    public static AnomalyEvent createNew(String metricKey, double anomalyScore, double anomalyThreshold, long timestamp) {
        AnomalyEvent event = new AnomalyEvent();
        event.eventId = UUID.randomUUID().toString();
        event.metricKey = metricKey;
        event.state = AnomalyLifecycleState.NEW;
        event.anomalyScore = anomalyScore;
        event.anomalyThreshold = anomalyThreshold;
        event.firstDetectedTime = timestamp;
        event.lastObservedTime = timestamp;
        event.lastStateChangeTime = timestamp;
        event.observationCount = 0;
        event.consecutiveNormalCount = 0;
        event.version = 0;
        return event;
    }

    public AnomalyEvent deepCopy() {
        AnomalyEvent copy = new AnomalyEvent();
        copy.eventId = this.eventId;
        copy.metricKey = this.metricKey;
        copy.state = this.state;
        copy.anomalyScore = this.anomalyScore;
        copy.anomalyThreshold = this.anomalyThreshold;
        copy.firstDetectedTime = this.firstDetectedTime;
        copy.lastObservedTime = this.lastObservedTime;
        copy.lastStateChangeTime = this.lastStateChangeTime;
        copy.recoveredTime = this.recoveredTime;
        copy.observationCount = this.observationCount;
        copy.consecutiveNormalCount = this.consecutiveNormalCount;
        copy.parentEventId = this.parentEventId;
        copy.recurrenceEventIds = new ArrayList<>(this.recurrenceEventIds);
        copy.interventionSource = this.interventionSource;
        copy.interventionReason = this.interventionReason;
        copy.lastInterventionTime = this.lastInterventionTime;
        copy.version = this.version;
        return copy;
    }

    public String getEventId() {
        return eventId;
    }

    public void setEventId(String eventId) {
        this.eventId = eventId;
    }

    public String getMetricKey() {
        return metricKey;
    }

    public void setMetricKey(String metricKey) {
        this.metricKey = metricKey;
    }

    public AnomalyLifecycleState getState() {
        return state;
    }

    public void setState(AnomalyLifecycleState state) {
        this.state = state;
    }

    public double getAnomalyScore() {
        return anomalyScore;
    }

    public void setAnomalyScore(double anomalyScore) {
        this.anomalyScore = anomalyScore;
    }

    public double getAnomalyThreshold() {
        return anomalyThreshold;
    }

    public void setAnomalyThreshold(double anomalyThreshold) {
        this.anomalyThreshold = anomalyThreshold;
    }

    public long getFirstDetectedTime() {
        return firstDetectedTime;
    }

    public void setFirstDetectedTime(long firstDetectedTime) {
        this.firstDetectedTime = firstDetectedTime;
    }

    public long getLastObservedTime() {
        return lastObservedTime;
    }

    public void setLastObservedTime(long lastObservedTime) {
        this.lastObservedTime = lastObservedTime;
    }

    public long getLastStateChangeTime() {
        return lastStateChangeTime;
    }

    public void setLastStateChangeTime(long lastStateChangeTime) {
        this.lastStateChangeTime = lastStateChangeTime;
    }

    public long getRecoveredTime() {
        return recoveredTime;
    }

    public void setRecoveredTime(long recoveredTime) {
        this.recoveredTime = recoveredTime;
    }

    public int getObservationCount() {
        return observationCount;
    }

    public void setObservationCount(int observationCount) {
        this.observationCount = observationCount;
    }

    public int getConsecutiveNormalCount() {
        return consecutiveNormalCount;
    }

    public void setConsecutiveNormalCount(int consecutiveNormalCount) {
        this.consecutiveNormalCount = consecutiveNormalCount;
    }

    public String getParentEventId() {
        return parentEventId;
    }

    public void setParentEventId(String parentEventId) {
        this.parentEventId = parentEventId;
    }

    public List<String> getRecurrenceEventIds() {
        return recurrenceEventIds;
    }

    public void setRecurrenceEventIds(List<String> recurrenceEventIds) {
        this.recurrenceEventIds = recurrenceEventIds;
    }

    public String getInterventionSource() {
        return interventionSource;
    }

    public void setInterventionSource(String interventionSource) {
        this.interventionSource = interventionSource;
    }

    public String getInterventionReason() {
        return interventionReason;
    }

    public void setInterventionReason(String interventionReason) {
        this.interventionReason = interventionReason;
    }

    public long getLastInterventionTime() {
        return lastInterventionTime;
    }

    public void setLastInterventionTime(long lastInterventionTime) {
        this.lastInterventionTime = lastInterventionTime;
    }

    public int getVersion() {
        return version;
    }

    public void setVersion(int version) {
        this.version = version;
    }

    public void incrementVersion() {
        this.version++;
    }

    public void incrementObservationCount() {
        this.observationCount++;
    }

    public void addRecurrenceEventId(String recurrenceEventId) {
        if (!this.recurrenceEventIds.contains(recurrenceEventId)) {
            this.recurrenceEventIds.add(recurrenceEventId);
        }
    }

    @Override
    public String toString() {
        return "AnomalyEvent{" +
                "eventId='" + eventId + '\'' +
                ", metricKey='" + metricKey + '\'' +
                ", state=" + state +
                ", anomalyScore=" + anomalyScore +
                ", firstDetectedTime=" + firstDetectedTime +
                ", lastObservedTime=" + lastObservedTime +
                ", observationCount=" + observationCount +
                ", version=" + version +
                '}';
    }
}
