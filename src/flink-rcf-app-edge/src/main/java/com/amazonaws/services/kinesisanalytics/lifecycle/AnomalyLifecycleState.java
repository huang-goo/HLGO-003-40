/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.lifecycle;

public enum AnomalyLifecycleState {

    NEW,

    DETECTED,

    OBSERVING,

    ACKNOWLEDGED,

    RECOVERING,

    RECOVERED,

    CLOSED,

    RECURRING;

    public boolean canTransitionTo(AnomalyLifecycleState target) {
        if (this == target) {
            return true;
        }
        switch (this) {
            case NEW:
                return target == DETECTED;
            case DETECTED:
                return target == OBSERVING || target == ACKNOWLEDGED || target == CLOSED;
            case OBSERVING:
                return target == ACKNOWLEDGED || target == RECOVERING || target == CLOSED || target == RECURRING;
            case ACKNOWLEDGED:
                return target == OBSERVING || target == RECOVERING || target == CLOSED;
            case RECOVERING:
                return target == RECOVERED || target == OBSERVING || target == RECURRING;
            case RECOVERED:
                return target == CLOSED || target == RECURRING;
            case CLOSED:
                return target == RECURRING;
            case RECURRING:
                return target == OBSERVING || target == ACKNOWLEDGED || target == CLOSED;
            default:
                return false;
        }
    }

    public boolean isTerminal() {
        return this == CLOSED;
    }

    public boolean isActive() {
        return this == NEW || this == DETECTED || this == OBSERVING || this == ACKNOWLEDGED
                || this == RECOVERING || this == RECURRING;
    }
}
