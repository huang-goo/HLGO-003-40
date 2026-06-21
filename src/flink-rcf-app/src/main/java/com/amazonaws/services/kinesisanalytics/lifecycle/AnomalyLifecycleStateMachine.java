/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.lifecycle;

import java.io.Serializable;

public class AnomalyLifecycleStateMachine implements Serializable {

    private static final long serialVersionUID = 1L;

    private final double anomalyThreshold;

    private final int requiredObservationsForDetected;

    private final int requiredConsecutiveNormalForRecovering;

    private final int requiredConsecutiveNormalForRecovered;

    private final long recurrenceWindowMs;

    public AnomalyLifecycleStateMachine(double anomalyThreshold,
                                         int requiredObservationsForDetected,
                                         int requiredConsecutiveNormalForRecovering,
                                         int requiredConsecutiveNormalForRecovered,
                                         long recurrenceWindowMs) {
        this.anomalyThreshold = anomalyThreshold;
        this.requiredObservationsForDetected = requiredObservationsForDetected;
        this.requiredConsecutiveNormalForRecovering = requiredConsecutiveNormalForRecovering;
        this.requiredConsecutiveNormalForRecovered = requiredConsecutiveNormalForRecovered;
        this.recurrenceWindowMs = recurrenceWindowMs;
    }

    public StateTransitionResult processObservation(AnomalyEvent event, double score, long timestamp) {
        if (event == null) {
            throw new IllegalArgumentException("event cannot be null");
        }

        AnomalyLifecycleState prevState = event.getState();
        event.setLastObservedTime(timestamp);
        event.setAnomalyScore(score);
        event.incrementObservationCount();

        boolean isAnomalous = score >= anomalyThreshold;
        if (isAnomalous) {
            event.setConsecutiveNormalCount(0);
        } else {
            event.setConsecutiveNormalCount(event.getConsecutiveNormalCount() + 1);
        }

        event.incrementVersion();

        switch (event.getState()) {
            case NEW:
                return handleNewState(event, isAnomalous, timestamp, prevState);
            case DETECTED:
                return handleDetectedState(event, isAnomalous, timestamp, prevState);
            case OBSERVING:
                return handleObservingState(event, isAnomalous, timestamp, prevState);
            case ACKNOWLEDGED:
                return handleAcknowledgedState(event, isAnomalous, timestamp, prevState);
            case RECOVERING:
                return handleRecoveringState(event, isAnomalous, timestamp, prevState);
            case RECOVERED:
                return handleRecoveredState(event, isAnomalous, timestamp, prevState);
            case CLOSED:
                return handleClosedState(event, isAnomalous, timestamp, prevState);
            case RECURRING:
                return handleRecurringState(event, isAnomalous, timestamp, prevState);
            default:
                return StateTransitionResult.noop(event, "Unknown state");
        }
    }

    private StateTransitionResult handleNewState(AnomalyEvent event, boolean isAnomalous,
                                                  long timestamp, AnomalyLifecycleState prevState) {
        if (isAnomalous) {
            if (event.getObservationCount() >= requiredObservationsForDetected) {
                return transitionTo(event, AnomalyLifecycleState.DETECTED, timestamp, prevState,
                        "Anomaly detected after " + event.getObservationCount() + " observations");
            }
        }
        return StateTransitionResult.noop(event, "Waiting for sufficient anomalous observations");
    }

    private StateTransitionResult handleDetectedState(AnomalyEvent event, boolean isAnomalous,
                                                       long timestamp, AnomalyLifecycleState prevState) {
        if (isAnomalous) {
            return transitionTo(event, AnomalyLifecycleState.OBSERVING, timestamp, prevState,
                    "Entering continuous observation state");
        }
        return StateTransitionResult.noop(event, "Single normal point, staying in DETECTED");
    }

    private StateTransitionResult handleObservingState(AnomalyEvent event, boolean isAnomalous,
                                                        long timestamp, AnomalyLifecycleState prevState) {
        if (!isAnomalous) {
            if (event.getConsecutiveNormalCount() >= requiredConsecutiveNormalForRecovering) {
                return transitionTo(event, AnomalyLifecycleState.RECOVERING, timestamp, prevState,
                        "Consecutive normal points reached threshold, entering RECOVERING");
            }
        }
        return StateTransitionResult.noop(event, "Continuous observation ongoing");
    }

    private StateTransitionResult handleAcknowledgedState(AnomalyEvent event, boolean isAnomalous,
                                                           long timestamp, AnomalyLifecycleState prevState) {
        if (!isAnomalous) {
            if (event.getConsecutiveNormalCount() >= requiredConsecutiveNormalForRecovering) {
                return transitionTo(event, AnomalyLifecycleState.RECOVERING, timestamp, prevState,
                        "Acknowledged event entering RECOVERING");
            }
        }
        return StateTransitionResult.noop(event, "Acknowledged, waiting for recovery");
    }

    private StateTransitionResult handleRecoveringState(AnomalyEvent event, boolean isAnomalous,
                                                         long timestamp, AnomalyLifecycleState prevState) {
        if (isAnomalous) {
            return transitionTo(event, AnomalyLifecycleState.OBSERVING, timestamp, prevState,
                    "Anomaly reappeared during recovery, back to OBSERVING");
        }
        if (event.getConsecutiveNormalCount() >= requiredConsecutiveNormalForRecovered) {
            event.setRecoveredTime(timestamp);
            return transitionTo(event, AnomalyLifecycleState.RECOVERED, timestamp, prevState,
                    "Fully recovered after sufficient normal observations");
        }
        return StateTransitionResult.noop(event, "Recovery in progress");
    }

    private StateTransitionResult handleRecoveredState(AnomalyEvent event, boolean isAnomalous,
                                                        long timestamp, AnomalyLifecycleState prevState) {
        if (isAnomalous) {
            long timeSinceRecovered = timestamp - event.getRecoveredTime();
            if (timeSinceRecovered <= recurrenceWindowMs) {
                return transitionTo(event, AnomalyLifecycleState.RECURRING, timestamp, prevState,
                        "Recurrence detected within window: " + timeSinceRecovered + "ms");
            } else {
                return transitionTo(event, AnomalyLifecycleState.RECURRING, timestamp, prevState,
                        "New anomaly after recovery, marking as RECURRING");
            }
        }
        long timeSinceRecovered = timestamp - event.getRecoveredTime();
        if (timeSinceRecovered > recurrenceWindowMs * 2) {
            return transitionTo(event, AnomalyLifecycleState.CLOSED, timestamp, prevState,
                    "Auto-closed after extended normal period");
        }
        return StateTransitionResult.noop(event, "Recovered, monitoring for recurrence");
    }

    private StateTransitionResult handleClosedState(AnomalyEvent event, boolean isAnomalous,
                                                     long timestamp, AnomalyLifecycleState prevState) {
        if (isAnomalous) {
            return transitionTo(event, AnomalyLifecycleState.RECURRING, timestamp, prevState,
                    "Anomaly reappeared on closed event");
        }
        return StateTransitionResult.noop(event, "Event closed, no action needed");
    }

    private StateTransitionResult handleRecurringState(AnomalyEvent event, boolean isAnomalous,
                                                        long timestamp, AnomalyLifecycleState prevState) {
        if (isAnomalous) {
            return transitionTo(event, AnomalyLifecycleState.OBSERVING, timestamp, prevState,
                    "Recurring anomaly confirmed, entering OBSERVING");
        }
        if (event.getConsecutiveNormalCount() >= requiredConsecutiveNormalForRecovering) {
            return transitionTo(event, AnomalyLifecycleState.RECOVERING, timestamp, prevState,
                    "Recurring event entering recovery");
        }
        return StateTransitionResult.noop(event, "Recurring event being monitored");
    }

    public StateTransitionResult applyIntervention(AnomalyEvent event, InterventionType intervention,
                                                    String source, String reason, long timestamp) {
        if (event == null) {
            throw new IllegalArgumentException("event cannot be null");
        }

        AnomalyLifecycleState prevState = event.getState();
        AnomalyLifecycleState targetState = intervention.getTargetState();

        if (intervention == InterventionType.RESET) {
            event.setState(AnomalyLifecycleState.NEW);
            event.setObservationCount(0);
            event.setConsecutiveNormalCount(0);
            event.setFirstDetectedTime(timestamp);
            event.setRecoveredTime(0);
            event.setLastStateChangeTime(timestamp);
            event.setInterventionSource(source);
            event.setInterventionReason(reason);
            event.setLastInterventionTime(timestamp);
            event.incrementVersion();
            return StateTransitionResult.changed(prevState, event,
                    "Reset by " + source + ": " + reason);
        }

        if (!prevState.canTransitionTo(targetState)) {
            return StateTransitionResult.invalid(prevState, targetState, event,
                    "Invalid state transition for intervention " + intervention);
        }

        if (prevState == targetState) {
            event.setInterventionSource(source);
            event.setInterventionReason(reason);
            event.setLastInterventionTime(timestamp);
            event.incrementVersion();
            return StateTransitionResult.noop(event, "Already in target state " + targetState);
        }

        event.setState(targetState);
        event.setLastStateChangeTime(timestamp);
        event.setInterventionSource(source);
        event.setInterventionReason(reason);
        event.setLastInterventionTime(timestamp);
        event.incrementVersion();

        if (targetState == AnomalyLifecycleState.RECOVERED) {
            event.setRecoveredTime(timestamp);
        }

        return StateTransitionResult.changed(prevState, event,
                "Intervention " + intervention + " applied by " + source + ": " + reason);
    }

    private StateTransitionResult transitionTo(AnomalyEvent event, AnomalyLifecycleState targetState,
                                                long timestamp, AnomalyLifecycleState prevState, String message) {
        if (prevState == targetState) {
            return StateTransitionResult.noop(event, message);
        }
        event.setState(targetState);
        event.setLastStateChangeTime(timestamp);
        event.incrementVersion();
        return StateTransitionResult.changed(prevState, event, message);
    }

    public boolean isWithinRecurrenceWindow(AnomalyEvent event, long timestamp) {
        if (event == null || event.getRecoveredTime() == 0) {
            return false;
        }
        return (timestamp - event.getRecoveredTime()) <= recurrenceWindowMs;
    }

    public double getAnomalyThreshold() {
        return anomalyThreshold;
    }

    public long getRecurrenceWindowMs() {
        return recurrenceWindowMs;
    }
}
