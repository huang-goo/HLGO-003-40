/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.lifecycle;

import org.junit.Before;
import org.junit.Test;
import static org.junit.Assert.*;

import java.util.Optional;

public class InMemoryAnomalyEventStoreTest {

    private InMemoryAnomalyEventStore store;

    @Before
    public void setUp() {
        store = new InMemoryAnomalyEventStore(10);
    }

    @Test
    public void testSaveAndFindLatest() {
        long t0 = System.currentTimeMillis();
        AnomalyEvent event = AnomalyEvent.createNew("metric1", 2.0, 1.5, t0);
        store.save("metric1", event);

        Optional<AnomalyEvent> found = store.findLatestByMetricKey("metric1");
        assertTrue(found.isPresent());
        assertEquals(event.getEventId(), found.get().getEventId());
    }

    @Test
    public void testFindNonExistentReturnsEmpty() {
        assertFalse(store.findLatestByMetricKey("nonexistent").isPresent());
        assertFalse(store.findActiveByMetricKey("nonexistent").isPresent());
    }

    @Test
    public void testUpdateExistingEvent() {
        long t0 = System.currentTimeMillis();
        AnomalyEvent event = AnomalyEvent.createNew("metric1", 2.0, 1.5, t0);
        store.save("metric1", event);

        event.setState(AnomalyLifecycleState.OBSERVING);
        event.setObservationCount(10);
        store.save("metric1", event);

        Optional<AnomalyEvent> found = store.findLatestByMetricKey("metric1");
        assertTrue(found.isPresent());
        assertEquals(AnomalyLifecycleState.OBSERVING, found.get().getState());
        assertEquals(10, found.get().getObservationCount());
        assertEquals(1, store.findAllByMetricKey("metric1").size());
    }

    @Test
    public void testFindActive() {
        long t0 = System.currentTimeMillis();
        AnomalyEvent activeEvent = AnomalyEvent.createNew("metric1", 2.0, 1.5, t0);
        activeEvent.setState(AnomalyLifecycleState.OBSERVING);
        store.save("metric1", activeEvent);

        AnomalyEvent closedEvent = AnomalyEvent.createNew("metric1", 2.0, 1.5, t0 + 1000);
        closedEvent.setState(AnomalyLifecycleState.CLOSED);
        store.save("metric1", closedEvent);

        Optional<AnomalyEvent> active = store.findActiveByMetricKey("metric1");
        assertTrue(active.isPresent());
        assertEquals(AnomalyLifecycleState.OBSERVING, active.get().getState());
    }

    @Test
    public void testFindClosedForRecurrence() {
        long t0 = System.currentTimeMillis();
        AnomalyEvent closedEvent = AnomalyEvent.createNew("metric1", 2.0, 1.5, t0);
        closedEvent.setState(AnomalyLifecycleState.CLOSED);
        closedEvent.setRecoveredTime(t0 + 5000);
        store.save("metric1", closedEvent);

        Optional<AnomalyEvent> found = store.findClosedForRecurrence("metric1", t0 + 6000, 3600_000L);
        assertTrue(found.isPresent());
        assertEquals(closedEvent.getEventId(), found.get().getEventId());

        Optional<AnomalyEvent> notFound = store.findClosedForRecurrence("metric1", t0 + 100000, 1000L);
        assertFalse(notFound.isPresent());
    }

    @Test
    public void testEviction() {
        InMemoryAnomalyEventStore smallStore = new InMemoryAnomalyEventStore(3);
        long t0 = System.currentTimeMillis();

        for (int i = 0; i < 5; i++) {
            AnomalyEvent e = AnomalyEvent.createNew("metric1", 2.0, 1.5, t0 + i * 1000);
            smallStore.save("metric1", e);
        }

        assertEquals(3, smallStore.findAllByMetricKey("metric1").size());
    }

    @Test
    public void testDelete() {
        long t0 = System.currentTimeMillis();
        AnomalyEvent e1 = AnomalyEvent.createNew("metric1", 2.0, 1.5, t0);
        store.save("metric1", e1);
        AnomalyEvent e2 = AnomalyEvent.createNew("metric1", 2.5, 1.5, t0 + 1000);
        store.save("metric1", e2);

        assertEquals(2, store.findAllByMetricKey("metric1").size());
        store.delete("metric1", e1.getEventId());
        assertEquals(1, store.findAllByMetricKey("metric1").size());
        assertEquals(e2.getEventId(), store.findLatestByMetricKey("metric1").get().getEventId());
    }

    @Test
    public void testDeepCopy() {
        long t0 = System.currentTimeMillis();
        AnomalyEvent event = AnomalyEvent.createNew("metric1", 2.0, 1.5, t0);
        store.save("metric1", event);

        AnomalyEvent retrieved = store.findLatestByMetricKey("metric1").get();
        retrieved.setObservationCount(999);

        AnomalyEvent retrievedAgain = store.findLatestByMetricKey("metric1").get();
        assertNotEquals(999, retrievedAgain.getObservationCount());
    }

    @Test
    public void testClear() {
        long t0 = System.currentTimeMillis();
        store.save("metric1", AnomalyEvent.createNew("metric1", 2.0, 1.5, t0));
        store.save("metric2", AnomalyEvent.createNew("metric2", 2.0, 1.5, t0));

        store.clear();
        assertFalse(store.findLatestByMetricKey("metric1").isPresent());
        assertFalse(store.findLatestByMetricKey("metric2").isPresent());
    }
}
