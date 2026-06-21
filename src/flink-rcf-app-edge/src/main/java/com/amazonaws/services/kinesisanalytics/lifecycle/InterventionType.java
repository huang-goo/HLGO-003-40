/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.lifecycle;

public enum InterventionType {

    ACKNOWLEDGE,

    SUPPRESS,

    CLOSE,

    REOPEN,

    RESET;

    public AnomalyLifecycleState getTargetState() {
        switch (this) {
            case ACKNOWLEDGE:
                return AnomalyLifecycleState.ACKNOWLEDGED;
            case SUPPRESS:
                return AnomalyLifecycleState.OBSERVING;
            case CLOSE:
                return AnomalyLifecycleState.CLOSED;
            case REOPEN:
                return AnomalyLifecycleState.RECURRING;
            case RESET:
                return AnomalyLifecycleState.NEW;
            default:
                return null;
        }
    }
}
