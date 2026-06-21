/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.lifecycle;

import org.junit.Before;
import org.junit.Test;
import static org.junit.Assert.*;

public class StateConsistencyValidatorTest {

    private StateConsistencyValidator validator;

    @Before
    public void setUp() {
        validator = new StateConsistencyValidator();
    }

    @Test
    public void testValidEvent() {
        long t0 = System.currentTimeMillis();
        AnomalyEvent event = AnomalyEvent.createNew("metric1", 2.0, 1.5, t0);
        event.setState(AnomalyLifecycleState.OBSERVING);
        event.setLastStateChangeTime(t0 + 1000);
        event.setLastObservedTime(t0 + 2000);
        event.incrementVersion();

        StateConsistencyValidator.ConsistencyReport report = validator.validate(event);
        assertTrue(report.isValid());
        assertTrue(report.getErrors().isEmpty());
    }

    @Test
    public void testNullEvent() {
        StateConsistencyValidator.ConsistencyReport report = validator.validate(null);
        assertFalse(report.isValid());
    }

    @Test
    public void testMissingRequiredFields() {
        AnomalyEvent event = new AnomalyEvent();
        StateConsistencyValidator.ConsistencyReport report = validator.validate(event);
        assertFalse(report.isValid());
    }

    @Test
    public void testInvalidTimeOrdering() {
        long t0 = System.currentTimeMillis();
        AnomalyEvent event = AnomalyEvent.createNew("metric1", 2.0, 1.5, t0);
        event.setLastObservedTime(t0 - 1000);
        StateConsistencyValidator.ConsistencyReport report = validator.validate(event);
        assertFalse(report.isValid());
        boolean hasTimeError = report.getErrors().stream().anyMatch(e -> e.contains("lastObservedTime"));
        assertTrue(hasTimeError);
    }

    @Test
    public void testInterventionConsistency() {
        long t0 = System.currentTimeMillis();
        AnomalyEvent event = AnomalyEvent.createNew("metric1", 2.0, 1.5, t0);
        event.setInterventionSource("user1");
        event.setLastInterventionTime(0);

        StateConsistencyValidator.ConsistencyReport report = validator.validate(event);
        assertFalse(report.isValid());
        boolean hasInterventionError = report.getErrors().stream()
                .anyMatch(e -> e.contains("Intervention"));
        assertTrue(hasInterventionError);
    }

    @Test
    public void testAcknowledgedWithoutIntervention() {
        long t0 = System.currentTimeMillis();
        AnomalyEvent event = AnomalyEvent.createNew("metric1", 2.0, 1.5, t0);
        event.setState(AnomalyLifecycleState.ACKNOWLEDGED);
        event.setLastStateChangeTime(t0 + 1000);
        event.setLastObservedTime(t0 + 2000);

        StateConsistencyValidator.ConsistencyReport report = validator.validate(event);
        assertTrue(report.isValid());
        boolean hasWarning = report.getWarnings().stream()
                .anyMatch(w -> w.contains("ACKNOWLEDGED"));
        assertTrue(hasWarning);
    }

    @Test
    public void testSelfReferencingRecurrence() {
        long t0 = System.currentTimeMillis();
        AnomalyEvent event = AnomalyEvent.createNew("metric1", 2.0, 1.5, t0);
        event.getRecurrenceEventIds().add(event.getEventId());
        event.setState(AnomalyLifecycleState.OBSERVING);
        event.setLastStateChangeTime(t0 + 1000);
        event.setLastObservedTime(t0 + 2000);

        StateConsistencyValidator.ConsistencyReport report = validator.validate(event);
        assertFalse(report.isValid());
    }

    @Test
    public void testNegativeVersion() {
        long t0 = System.currentTimeMillis();
        AnomalyEvent event = AnomalyEvent.createNew("metric1", 2.0, 1.5, t0);
        event.setVersion(-1);

        StateConsistencyValidator.ConsistencyReport report = validator.validate(event);
        assertFalse(report.isValid());
    }
}
