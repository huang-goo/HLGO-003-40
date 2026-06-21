/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.lifecycle;

import java.io.Serializable;

public class StateTransitionResult implements Serializable {

    private static final long serialVersionUID = 1L;

    private final boolean success;

    private final boolean stateChanged;

    private final AnomalyLifecycleState previousState;

    private final AnomalyLifecycleState currentState;

    private final AnomalyEvent event;

    private final String message;

    private StateTransitionResult(boolean success, boolean stateChanged,
                                   AnomalyLifecycleState previousState,
                                   AnomalyLifecycleState currentState,
                                   AnomalyEvent event, String message) {
        this.success = success;
        this.stateChanged = stateChanged;
        this.previousState = previousState;
        this.currentState = currentState;
        this.event = event;
        this.message = message;
    }

    public static StateTransitionResult noop(AnomalyEvent event, String message) {
        return new StateTransitionResult(true, false, event.getState(), event.getState(), event, message);
    }

    public static StateTransitionResult changed(AnomalyLifecycleState previousState,
                                                 AnomalyEvent event, String message) {
        return new StateTransitionResult(true, true, previousState, event.getState(), event, message);
    }

    public static StateTransitionResult invalid(AnomalyLifecycleState from,
                                                 AnomalyLifecycleState to,
                                                 AnomalyEvent event, String message) {
        return new StateTransitionResult(false, false, from, to, event, message);
    }

    public boolean isSuccess() {
        return success;
    }

    public boolean isStateChanged() {
        return stateChanged;
    }

    public AnomalyLifecycleState getPreviousState() {
        return previousState;
    }

    public AnomalyLifecycleState getCurrentState() {
        return currentState;
    }

    public AnomalyEvent getEvent() {
        return event;
    }

    public String getMessage() {
        return message;
    }
}
