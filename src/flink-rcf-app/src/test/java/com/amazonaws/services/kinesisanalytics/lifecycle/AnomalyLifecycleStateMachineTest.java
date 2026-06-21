/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.lifecycle;

import org.junit.Before;
import org.junit.Test;
import static org.junit.Assert.*;

public class AnomalyLifecycleStateMachineTest {

    private AnomalyLifecycleStateMachine stateMachine;
    private static final double THRESHOLD = 1.5;
    private static final long ONE_HOUR_MS = 3600_000L;

    @Before
    public void setUp() {
        stateMachine = new AnomalyLifecycleStateMachine(THRESHOLD, 3, 5, 10, ONE_HOUR_MS);
    }

    @Test
    public void testFullLifecycleNewToClosed() {
        long t0 = System.currentTimeMillis();
        AnomalyEvent event = AnomalyEvent.createNew("test_metric", 2.0, THRESHOLD, t0);

        StateTransitionResult r1 = stateMachine.processObservation(event, 2.0, t0);
        assertEquals(AnomalyLifecycleState.NEW, r1.getCurrentState());

        StateTransitionResult r2 = stateMachine.processObservation(event, 2.0, t0 + 1000);
        assertEquals(AnomalyLifecycleState.NEW, r2.getCurrentState());

        StateTransitionResult r3 = stateMachine.processObservation(event, 2.0, t0 + 2000);
        assertEquals(AnomalyLifecycleState.DETECTED, r3.getCurrentState());
        assertTrue(r3.isStateChanged());

        StateTransitionResult r4 = stateMachine.processObservation(event, 2.0, t0 + 3000);
        assertEquals(AnomalyLifecycleState.OBSERVING, r4.getCurrentState());

        for (int i = 0; i < 5; i++) {
            stateMachine.processObservation(event, 0.5, t0 + 4000 + i * 1000);
        }
        StateTransitionResult rRecovering = stateMachine.processObservation(event, 0.5, t0 + 10000);
        assertEquals(AnomalyLifecycleState.RECOVERING, rRecovering.getCurrentState());

        for (int i = 0; i < 5; i++) {
            stateMachine.processObservation(event, 0.5, t0 + 11000 + i * 1000);
        }
        StateTransitionResult rRecovered = stateMachine.processObservation(event, 0.5, t0 + 20000);
        assertEquals(AnomalyLifecycleState.RECOVERED, rRecovered.getCurrentState());
        assertTrue(rRecovered.getEvent().getRecoveredTime() > 0);
    }

    @Test
    public void testIdempotentStateTransition() {
        long t0 = System.currentTimeMillis();
        AnomalyEvent event = AnomalyEvent.createNew("test_metric", 2.0, THRESHOLD, t0);

        stateMachine.processObservation(event, 2.0, t0);
        stateMachine.processObservation(event, 2.0, t0 + 1000);
        StateTransitionResult r1 = stateMachine.processObservation(event, 2.0, t0 + 2000);
        assertEquals(AnomalyLifecycleState.DETECTED, r1.getCurrentState());
        assertTrue(r1.isStateChanged());

        StateTransitionResult r2 = stateMachine.processObservation(event, 2.0, t0 + 2500);
        assertEquals(AnomalyLifecycleState.OBSERVING, r2.getCurrentState());
        assertTrue(r2.isStateChanged());

        StateTransitionResult r3 = stateMachine.processObservation(event, 2.0, t0 + 3000);
        assertEquals(AnomalyLifecycleState.OBSERVING, r3.getCurrentState());
        assertFalse("Idempotent transition should not report stateChanged", r3.isStateChanged());

        StateTransitionResult r4 = stateMachine.processObservation(event, 2.0, t0 + 3500);
        assertEquals(AnomalyLifecycleState.OBSERVING, r4.getCurrentState());
        assertFalse("Repeated same state should be idempotent", r4.isStateChanged());
    }

    @Test
    public void testRecoveryInterruptedByAnomaly() {
        long t0 = System.currentTimeMillis();
        AnomalyEvent event = AnomalyEvent.createNew("test_metric", 2.0, THRESHOLD, t0);

        for (int i = 0; i < 5; i++) {
            stateMachine.processObservation(event, 2.0, t0 + i * 1000);
        }
        assertEquals(AnomalyLifecycleState.OBSERVING, event.getState());

        for (int i = 0; i < 4; i++) {
            stateMachine.processObservation(event, 0.5, t0 + 5000 + i * 1000);
        }
        assertEquals(AnomalyLifecycleState.OBSERVING, event.getState());

        StateTransitionResult interrupted = stateMachine.processObservation(event, 2.5, t0 + 10000);
        assertEquals(AnomalyLifecycleState.OBSERVING, interrupted.getCurrentState());
        assertEquals(0, interrupted.getEvent().getConsecutiveNormalCount());
    }

    @Test
    public void testRecurrenceWithinWindow() {
        long t0 = System.currentTimeMillis();
        AnomalyEvent event = AnomalyEvent.createNew("test_metric", 2.0, THRESHOLD, t0);

        for (int i = 0; i < 20; i++) {
            stateMachine.processObservation(event, i < 5 ? 2.0 : 0.5, t0 + i * 1000);
        }
        assertEquals(AnomalyLifecycleState.RECOVERED, event.getState());
        assertTrue(stateMachine.isWithinRecurrenceWindow(event, event.getRecoveredTime() + 1000));

        StateTransitionResult recur = stateMachine.processObservation(event, 3.0, event.getRecoveredTime() + 1000);
        assertEquals(AnomalyLifecycleState.RECURRING, recur.getCurrentState());
        assertTrue(recur.isStateChanged());
    }

    @Test
    public void testManualIntervention() {
        long t0 = System.currentTimeMillis();
        AnomalyEvent event = AnomalyEvent.createNew("test_metric", 2.0, THRESHOLD, t0);

        for (int i = 0; i < 5; i++) {
            stateMachine.processObservation(event, 2.0, t0 + i * 1000);
        }
        assertEquals(AnomalyLifecycleState.OBSERVING, event.getState());

        StateTransitionResult ack = stateMachine.applyIntervention(
                event, InterventionType.ACKNOWLEDGE, "user_alice", "已确认", t0 + 6000);
        assertEquals(AnomalyLifecycleState.ACKNOWLEDGED, ack.getCurrentState());
        assertEquals("user_alice", ack.getEvent().getInterventionSource());
        assertEquals("已确认", ack.getEvent().getInterventionReason());

        StateTransitionResult close = stateMachine.applyIntervention(
                event, InterventionType.CLOSE, "user_alice", "人工关闭", t0 + 7000);
        assertEquals(AnomalyLifecycleState.CLOSED, close.getCurrentState());
    }

    @Test
    public void testInvalidInterventionRejected() {
        long t0 = System.currentTimeMillis();
        AnomalyEvent event = AnomalyEvent.createNew("test_metric", 2.0, THRESHOLD, t0);
        assertEquals(AnomalyLifecycleState.NEW, event.getState());

        StateTransitionResult result = stateMachine.applyIntervention(
                event, InterventionType.CLOSE, "user_x", "尝试关闭", t0);
        assertFalse(result.isSuccess());
        assertEquals(AnomalyLifecycleState.NEW, event.getState());
    }

    @Test
    public void testResetIntervention() {
        long t0 = System.currentTimeMillis();
        AnomalyEvent event = AnomalyEvent.createNew("test_metric", 2.0, THRESHOLD, t0);

        for (int i = 0; i < 10; i++) {
            stateMachine.processObservation(event, 2.0, t0 + i * 1000);
        }
        assertTrue(event.getObservationCount() >= 5);
        assertEquals(AnomalyLifecycleState.OBSERVING, event.getState());

        StateTransitionResult reset = stateMachine.applyIntervention(
                event, InterventionType.RESET, "admin", "系统重置", t0 + 20000);
        assertTrue(reset.isSuccess());
        assertEquals(AnomalyLifecycleState.NEW, reset.getCurrentState());
        assertEquals(0, reset.getEvent().getObservationCount());
    }
}
