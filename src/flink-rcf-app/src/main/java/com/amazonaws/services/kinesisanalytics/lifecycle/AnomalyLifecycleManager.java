/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.lifecycle;

import com.amazonaws.services.timestream.TimestreamPoint;
import com.amazonaws.services.timestreamwrite.model.MeasureValueType;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public class AnomalyLifecycleManager implements Serializable {

    private static final long serialVersionUID = 1L;

    private final AnomalyLifecycleStateMachine stateMachine;

    private final AnomalyEventStore eventStore;

    private final StateConsistencyValidator validator;

    private final boolean backwardCompatibleMode;

    public AnomalyLifecycleManager(double anomalyThreshold,
                                   int requiredObservationsForDetected,
                                   int requiredConsecutiveNormalForRecovering,
                                   int requiredConsecutiveNormalForRecovered,
                                   long recurrenceWindowMs,
                                   boolean backwardCompatibleMode) {
        this.stateMachine = new AnomalyLifecycleStateMachine(
                anomalyThreshold,
                requiredObservationsForDetected,
                requiredConsecutiveNormalForRecovering,
                requiredConsecutiveNormalForRecovered,
                recurrenceWindowMs
        );
        this.eventStore = new InMemoryAnomalyEventStore();
        this.validator = new StateConsistencyValidator();
        this.backwardCompatibleMode = backwardCompatibleMode;
    }

    public AnomalyLifecycleManager(double anomalyThreshold) {
        this(anomalyThreshold, 3, 5, 10, 3600_000L, true);
    }

    public LifecycleProcessingResult process(String metricKey, double anomalyScore, long timestamp) {
        Optional<AnomalyEvent> activeOpt = eventStore.findActiveByMetricKey(metricKey);
        AnomalyEvent event;

        if (activeOpt.isPresent()) {
            event = activeOpt.get();
        } else {
            Optional<AnomalyEvent> closedOpt = eventStore.findClosedForRecurrence(
                    metricKey, timestamp, stateMachine.getRecurrenceWindowMs());

            if (closedOpt.isPresent() && anomalyScore >= stateMachine.getAnomalyThreshold()) {
                AnomalyEvent closedEvent = closedOpt.get();
                event = AnomalyEvent.createNew(metricKey, anomalyScore, stateMachine.getAnomalyThreshold(), timestamp);
                event.setParentEventId(closedEvent.getEventId());
                closedEvent.addRecurrenceEventId(event.getEventId());
                eventStore.save(metricKey, closedEvent);
                StateTransitionResult recurResult = stateMachine.applyIntervention(
                        event, InterventionType.REOPEN, "SYSTEM",
                        "Recurrence of event " + closedEvent.getEventId(), timestamp);
                event = recurResult.getEvent();
            } else if (anomalyScore >= stateMachine.getAnomalyThreshold()) {
                event = AnomalyEvent.createNew(metricKey, anomalyScore, stateMachine.getAnomalyThreshold(), timestamp);
            } else {
                return new LifecycleProcessingResult(anomalyScore, null, backwardCompatibleMode);
            }
        }

        StateTransitionResult transitionResult = stateMachine.processObservation(event, anomalyScore, timestamp);
        event = transitionResult.getEvent();

        StateConsistencyValidator.ConsistencyReport report = validator.validate(event);

        eventStore.save(metricKey, event);

        return new LifecycleProcessingResult(anomalyScore, event, transitionResult, report, backwardCompatibleMode);
    }

    public LifecycleProcessingResult applyIntervention(String metricKey, String eventId,
                                                        InterventionType intervention,
                                                        String source, String reason, long timestamp) {
        Optional<AnomalyEvent> eventOpt = eventStore.findAllByMetricKey(metricKey).stream()
                .filter(e -> e.getEventId().equals(eventId))
                .findFirst();

        if (!eventOpt.isPresent()) {
            throw new IllegalArgumentException("Event not found: " + eventId + " for metric: " + metricKey);
        }

        AnomalyEvent event = eventOpt.get();
        StateTransitionResult transitionResult = stateMachine.applyIntervention(event, intervention, source, reason, timestamp);
        event = transitionResult.getEvent();

        StateConsistencyValidator.ConsistencyReport report = validator.validate(event);

        eventStore.save(metricKey, event);

        return new LifecycleProcessingResult(event.getAnomalyScore(), event, transitionResult, report, backwardCompatibleMode);
    }

    public Optional<AnomalyEvent> getActiveEvent(String metricKey) {
        return eventStore.findActiveByMetricKey(metricKey);
    }

    public Optional<AnomalyEvent> getLatestEvent(String metricKey) {
        return eventStore.findLatestByMetricKey(metricKey);
    }

    public List<AnomalyEvent> getAllEvents(String metricKey) {
        return new ArrayList<>(eventStore.findAllByMetricKey(metricKey));
    }

    public AnomalyEventStore getEventStore() {
        return eventStore;
    }

    public AnomalyLifecycleStateMachine getStateMachine() {
        return stateMachine;
    }

    public StateConsistencyValidator getValidator() {
        return validator;
    }

    public static class LifecycleProcessingResult implements Serializable {

        private static final long serialVersionUID = 1L;

        private final double anomalyScore;

        private final AnomalyEvent event;

        private final StateTransitionResult transitionResult;

        private final StateConsistencyValidator.ConsistencyReport consistencyReport;

        private final boolean backwardCompatibleMode;

        public LifecycleProcessingResult(double anomalyScore, AnomalyEvent event, boolean backwardCompatibleMode) {
            this(anomalyScore, event, null, null, backwardCompatibleMode);
        }

        public LifecycleProcessingResult(double anomalyScore, AnomalyEvent event,
                                          StateTransitionResult transitionResult,
                                          StateConsistencyValidator.ConsistencyReport consistencyReport,
                                          boolean backwardCompatibleMode) {
            this.anomalyScore = anomalyScore;
            this.event = event;
            this.transitionResult = transitionResult;
            this.consistencyReport = consistencyReport;
            this.backwardCompatibleMode = backwardCompatibleMode;
        }

        public double getAnomalyScore() {
            return anomalyScore;
        }

        public AnomalyEvent getEvent() {
            return event;
        }

        public StateTransitionResult getTransitionResult() {
            return transitionResult;
        }

        public StateConsistencyValidator.ConsistencyReport getConsistencyReport() {
            return consistencyReport;
        }

        public boolean hasLifecycleData() {
            return event != null;
        }

        public Map<String, String> toMeasureMap() {
            Map<String, String> measures = new HashMap<>();

            measures.put("anomaly_score", Double.toString(anomalyScore));

            if (!backwardCompatibleMode || event != null) {
                if (event != null) {
                    measures.put("lifecycle_state", event.getState().name());
                    measures.put("event_id", event.getEventId());
                    measures.put("metric_key", event.getMetricKey());
                    measures.put("anomaly_threshold", Double.toString(event.getAnomalyThreshold()));
                    measures.put("first_detected_time", Long.toString(event.getFirstDetectedTime()));
                    measures.put("last_observed_time", Long.toString(event.getLastObservedTime()));
                    measures.put("last_state_change_time", Long.toString(event.getLastStateChangeTime()));
                    measures.put("observation_count", Integer.toString(event.getObservationCount()));
                    measures.put("consecutive_normal_count", Integer.toString(event.getConsecutiveNormalCount()));
                    measures.put("event_version", Integer.toString(event.getVersion()));

                    if (event.getRecoveredTime() > 0) {
                        measures.put("recovered_time", Long.toString(event.getRecoveredTime()));
                    }
                    if (event.getParentEventId() != null) {
                        measures.put("parent_event_id", event.getParentEventId());
                    }
                    if (event.getInterventionSource() != null) {
                        measures.put("intervention_source", event.getInterventionSource());
                    }
                    if (event.getInterventionReason() != null) {
                        measures.put("intervention_reason", event.getInterventionReason());
                    }
                    if (transitionResult != null) {
                        measures.put("state_changed", Boolean.toString(transitionResult.isStateChanged()));
                        measures.put("transition_message", transitionResult.getMessage());
                        if (transitionResult.getPreviousState() != null) {
                            measures.put("previous_state", transitionResult.getPreviousState().name());
                        }
                    }
                    if (consistencyReport != null) {
                        measures.put("consistent", Boolean.toString(consistencyReport.isValid()));
                        if (!consistencyReport.getErrors().isEmpty()) {
                            measures.put("consistency_errors", String.join(";", consistencyReport.getErrors()));
                        }
                        if (!consistencyReport.getWarnings().isEmpty()) {
                            measures.put("consistency_warnings", String.join(";", consistencyReport.getWarnings()));
                        }
                    }
                }
            }

            return measures;
        }

        public List<TimestreamPoint> toTimestreamPoints(TimestreamPoint container) {
            List<TimestreamPoint> points = new ArrayList<>();
            Map<String, String> measures = toMeasureMap();

            for (Map.Entry<String, String> entry : measures.entrySet()) {
                String key = entry.getKey();
                String value = entry.getValue();
                MeasureValueType valueType = MeasureValueType.DOUBLE;
                if ("lifecycle_state".equals(key) || "event_id".equals(key) || "metric_key".equals(key)
                        || "parent_event_id".equals(key) || "intervention_source".equals(key)
                        || "intervention_reason".equals(key) || "transition_message".equals(key)
                        || "previous_state".equals(key) || "consistency_errors".equals(key)
                        || "consistency_warnings".equals(key)) {
                    valueType = MeasureValueType.VARCHAR;
                }
                points.add(new TimestreamPoint(container, key, value, valueType));
            }

            return points;
        }
    }
}
