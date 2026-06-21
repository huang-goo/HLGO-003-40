/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.lifecycle;

import org.junit.Test;
import static org.junit.Assert.*;

public class AnomalyLifecycleStateTest {

    @Test
    public void testValidTransitions() {
        assertTrue(AnomalyLifecycleState.NEW.canTransitionTo(AnomalyLifecycleState.DETECTED));
        assertTrue(AnomalyLifecycleState.DETECTED.canTransitionTo(AnomalyLifecycleState.OBSERVING));
        assertTrue(AnomalyLifecycleState.OBSERVING.canTransitionTo(AnomalyLifecycleState.RECOVERING));
        assertTrue(AnomalyLifecycleState.RECOVERING.canTransitionTo(AnomalyLifecycleState.RECOVERED));
        assertTrue(AnomalyLifecycleState.RECOVERED.canTransitionTo(AnomalyLifecycleState.CLOSED));
        assertTrue(AnomalyLifecycleState.CLOSED.canTransitionTo(AnomalyLifecycleState.RECURRING));
    }

    @Test
    public void testInvalidTransitions() {
        assertFalse(AnomalyLifecycleState.NEW.canTransitionTo(AnomalyLifecycleState.OBSERVING));
        assertFalse(AnomalyLifecycleState.DETECTED.canTransitionTo(AnomalyLifecycleState.RECOVERED));
        assertFalse(AnomalyLifecycleState.RECOVERED.canTransitionTo(AnomalyLifecycleState.DETECTED));
    }

    @Test
    public void testIdempotentTransitions() {
        for (AnomalyLifecycleState state : AnomalyLifecycleState.values()) {
            assertTrue("State " + state + " should be able to transition to itself",
                    state.canTransitionTo(state));
        }
    }

    @Test
    public void testIsTerminal() {
        assertTrue(AnomalyLifecycleState.CLOSED.isTerminal());
        assertFalse(AnomalyLifecycleState.NEW.isTerminal());
        assertFalse(AnomalyLifecycleState.OBSERVING.isTerminal());
    }

    @Test
    public void testIsActive() {
        assertTrue(AnomalyLifecycleState.NEW.isActive());
        assertTrue(AnomalyLifecycleState.DETECTED.isActive());
        assertTrue(AnomalyLifecycleState.OBSERVING.isActive());
        assertTrue(AnomalyLifecycleState.ACKNOWLEDGED.isActive());
        assertTrue(AnomalyLifecycleState.RECOVERING.isActive());
        assertTrue(AnomalyLifecycleState.RECURRING.isActive());
        assertFalse(AnomalyLifecycleState.RECOVERED.isActive());
        assertFalse(AnomalyLifecycleState.CLOSED.isActive());
    }
}
