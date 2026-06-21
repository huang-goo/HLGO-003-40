/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.lifecycle;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

public class StateConsistencyValidator implements Serializable {

    private static final long serialVersionUID = 1L;

    public static class ConsistencyReport implements Serializable {
        private static final long serialVersionUID = 1L;
        private boolean valid;
        private final List<String> errors;
        private final List<String> warnings;

        public ConsistencyReport() {
            this.valid = true;
            this.errors = new ArrayList<>();
            this.warnings = new ArrayList<>();
        }

        public void addError(String error) {
            this.valid = false;
            this.errors.add(error);
        }

        public void addWarning(String warning) {
            this.warnings.add(warning);
        }

        public boolean isValid() {
            return valid;
        }

        public List<String> getErrors() {
            return errors;
        }

        public List<String> getWarnings() {
            return warnings;
        }

        @Override
        public String toString() {
            return "ConsistencyReport{valid=" + valid +
                    ", errors=" + errors +
                    ", warnings=" + warnings + '}';
        }
    }

    public ConsistencyReport validate(AnomalyEvent event) {
        ConsistencyReport report = new ConsistencyReport();
        if (event == null) {
            report.addError("Event is null");
            return report;
        }

        validateRequiredFields(event, report);
        validateTimeFields(event, report);
        validateStateConsistency(event, report);
        validateInterventionConsistency(event, report);
        validateRecurrenceConsistency(event, report);
        validateVersion(event, report);

        return report;
    }

    private void validateRequiredFields(AnomalyEvent event, ConsistencyReport report) {
        if (event.getEventId() == null || event.getEventId().isEmpty()) {
            report.addError("eventId is null or empty");
        }
        if (event.getMetricKey() == null || event.getMetricKey().isEmpty()) {
            report.addError("metricKey is null or empty");
        }
        if (event.getState() == null) {
            report.addError("state is null");
        }
    }

    private void validateTimeFields(AnomalyEvent event, ConsistencyReport report) {
        if (event.getFirstDetectedTime() <= 0) {
            report.addError("firstDetectedTime must be positive");
        }
        if (event.getLastObservedTime() < event.getFirstDetectedTime()) {
            report.addError("lastObservedTime (" + event.getLastObservedTime() +
                    ") cannot be before firstDetectedTime (" + event.getFirstDetectedTime() + ")");
        }
        if (event.getLastStateChangeTime() < event.getFirstDetectedTime()) {
            report.addError("lastStateChangeTime (" + event.getLastStateChangeTime() +
                    ") cannot be before firstDetectedTime (" + event.getFirstDetectedTime() + ")");
        }
        if (event.getState() == AnomalyLifecycleState.RECOVERED
                || event.getState() == AnomalyLifecycleState.CLOSED
                || event.getState() == AnomalyLifecycleState.RECURRING) {
            if (event.getRecoveredTime() > 0 && event.getRecoveredTime() < event.getFirstDetectedTime()) {
                report.addError("recoveredTime cannot be before firstDetectedTime");
            }
        }
    }

    private void validateStateConsistency(AnomalyEvent event, ConsistencyReport report) {
        if (event.getState() == null) {
            return;
        }
        if (event.getState() == AnomalyLifecycleState.RECOVERED || event.getState() == AnomalyLifecycleState.CLOSED) {
            if (event.getConsecutiveNormalCount() == 0 && event.getRecoveredTime() == 0) {
                report.addWarning("Event in " + event.getState() + " state has no consecutive normal count or recoveredTime");
            }
        }
        if (event.getState().isActive() && event.getAnomalyScore() < event.getAnomalyThreshold()
                && event.getConsecutiveNormalCount() == 0) {
            report.addWarning("Active event has normal score but zero consecutive normal count");
        }
    }

    private void validateInterventionConsistency(AnomalyEvent event, ConsistencyReport report) {
        boolean hasInterventionSource = event.getInterventionSource() != null && !event.getInterventionSource().isEmpty();
        boolean hasInterventionTime = event.getLastInterventionTime() > 0;
        boolean hasInterventionReason = event.getInterventionReason() != null;

        if (hasInterventionSource != hasInterventionTime) {
            report.addError("Intervention source and time must be set together");
        }
        if (hasInterventionSource && !hasInterventionReason) {
            report.addWarning("Intervention applied without reason");
        }
        if (hasInterventionTime && event.getLastInterventionTime() < event.getFirstDetectedTime()) {
            report.addError("Intervention time cannot be before firstDetectedTime");
        }
        if (event.getState() != null && event.getState() == AnomalyLifecycleState.ACKNOWLEDGED && !hasInterventionSource) {
            report.addWarning("ACKNOWLEDGED state without recorded intervention");
        }
    }

    private void validateRecurrenceConsistency(AnomalyEvent event, ConsistencyReport report) {
        if (event.getState() != null && event.getState() == AnomalyLifecycleState.RECURRING) {
            if (event.getParentEventId() == null || event.getParentEventId().isEmpty()) {
                report.addWarning("RECURRING event has no parentEventId");
            }
        }
        if (event.getRecurrenceEventIds() != null) {
            for (String recurrenceId : event.getRecurrenceEventIds()) {
                if (recurrenceId == null || recurrenceId.isEmpty()) {
                    report.addError("Empty recurrence event ID in list");
                }
                if (recurrenceId.equals(event.getEventId())) {
                    report.addError("Event cannot reference itself as recurrence");
                }
            }
        }
    }

    private void validateVersion(AnomalyEvent event, ConsistencyReport report) {
        if (event.getVersion() < 0) {
            report.addError("version cannot be negative");
        }
        if (event.getState() != null && event.getVersion() == 0 && event.getState() != AnomalyLifecycleState.NEW) {
            report.addWarning("Non-NEW state has version 0");
        }
    }
}
