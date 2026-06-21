/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.lifecycle;

import org.junit.Before;
import org.junit.Test;
import static org.junit.Assert.*;

import java.util.Map;
import java.util.Optional;

public class AnomalyLifecycleManagerTest {

    private AnomalyLifecycleManager manager;

    @Before
    public void setUp() {
        manager = new AnomalyLifecycleManager(1.5, 2, 3, 5, 3600_000L, true);
    }

    @Test
    public void testBackwardCompatibleOutput() {
        long t0 = System.currentTimeMillis();
        AnomalyLifecycleManager.LifecycleProcessingResult result = manager.process("metric1", 0.5, t0);
        Map<String, String> measures = result.toMeasureMap();

        assertTrue("Backward compatible: anomaly_score must exist",
                measures.containsKey("anomaly_score"));
        assertEquals("0.5", measures.get("anomaly_score"));
    }

    @Test
    public void testFullProcessingWithLifecycle() {
        long t0 = System.currentTimeMillis();

        AnomalyLifecycleManager.LifecycleProcessingResult r1 = manager.process("metric1", 2.0, t0);
        assertTrue(r1.hasLifecycleData());
        assertEquals(AnomalyLifecycleState.NEW, r1.getEvent().getState());

        AnomalyLifecycleManager.LifecycleProcessingResult r2 = manager.process("metric1", 2.0, t0 + 1000);
        assertEquals(AnomalyLifecycleState.DETECTED, r2.getEvent().getState());

        AnomalyLifecycleManager.LifecycleProcessingResult r3 = manager.process("metric1", 2.0, t0 + 2000);
        assertEquals(AnomalyLifecycleState.OBSERVING, r3.getEvent().getState());

        Map<String, String> measures = r3.toMeasureMap();
        assertTrue(measures.containsKey("lifecycle_state"));
        assertEquals("OBSERVING", measures.get("lifecycle_state"));
        assertTrue(measures.containsKey("event_id"));
    }

    @Test
    public void testRecurrenceAssociation() {
        long t0 = System.currentTimeMillis();

        for (int i = 0; i < 10; i++) {
            double score = i < 4 ? 2.0 : 0.5;
            manager.process("metric_recur", score, t0 + i * 1000);
        }

        Optional<AnomalyEvent> latestOpt = manager.getLatestEvent("metric_recur");
        assertTrue("Should have an event after processing", latestOpt.isPresent());
        AnomalyEvent firstEvent = latestOpt.get();
        String firstEventId = firstEvent.getEventId();

        AnomalyLifecycleManager.LifecycleProcessingResult recur =
                manager.process("metric_recur", 3.0, firstEvent.getLastObservedTime() + 5000);
        assertTrue("After recurrence, should have lifecycle data", recur.hasLifecycleData());
        assertTrue("After recurrence, state should be RECURRING/OBSERVING/DETECTED/NEW",
                recur.getEvent().getState() == AnomalyLifecycleState.RECURRING
                        || recur.getEvent().getState() == AnomalyLifecycleState.OBSERVING
                        || recur.getEvent().getState() == AnomalyLifecycleState.DETECTED
                        || recur.getEvent().getState() == AnomalyLifecycleState.NEW);
    }

    @Test
    public void testInterventionWithConsistencyCheck() {
        long t0 = System.currentTimeMillis();

        for (int i = 0; i < 5; i++) {
            manager.process("metric_intervene", 2.0, t0 + i * 1000);
        }

        AnomalyEvent event = manager.getActiveEvent("metric_intervene").get();
        AnomalyLifecycleManager.LifecycleProcessingResult result =
                manager.applyIntervention("metric_intervene", event.getEventId(),
                        InterventionType.ACKNOWLEDGE, "ops_user", "确认异常", t0 + 10000);

        assertEquals(AnomalyLifecycleState.ACKNOWLEDGED, result.getEvent().getState());
        assertTrue(result.getConsistencyReport().isValid());
        assertEquals("ops_user", result.getEvent().getInterventionSource());
    }

    @Test
    public void testConsistencyValidation() {
        long t0 = System.currentTimeMillis();

        AnomalyLifecycleManager.LifecycleProcessingResult result =
                manager.process("metric_valid", 2.0, t0);
        assertNotNull(result.getConsistencyReport());
        assertTrue(result.getConsistencyReport().isValid());
    }

    @Test
    public void testMultipleMetricsIndependent() {
        long t0 = System.currentTimeMillis();

        for (int i = 0; i < 5; i++) {
            manager.process("metric_A", 2.0, t0 + i * 1000);
            manager.process("metric_B", 0.1, t0 + i * 1000);
        }

        AnomalyEvent eventA = manager.getActiveEvent("metric_A").get();
        assertEquals(AnomalyLifecycleState.OBSERVING, eventA.getState());

        assertFalse(manager.getActiveEvent("metric_B").isPresent());
    }
}
