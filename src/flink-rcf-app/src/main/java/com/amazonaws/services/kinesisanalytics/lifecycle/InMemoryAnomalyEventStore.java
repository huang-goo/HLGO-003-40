/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.lifecycle;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public class InMemoryAnomalyEventStore implements AnomalyEventStore {

    private static final long serialVersionUID = 1L;

    private final Map<String, LinkedList<AnomalyEvent>> eventsByMetricKey;

    private final int maxEventsPerMetric;

    public InMemoryAnomalyEventStore() {
        this(100);
    }

    public InMemoryAnomalyEventStore(int maxEventsPerMetric) {
        this.eventsByMetricKey = new HashMap<>();
        this.maxEventsPerMetric = maxEventsPerMetric;
    }

    @Override
    public void save(String metricKey, AnomalyEvent event) {
        if (metricKey == null || event == null) {
            throw new IllegalArgumentException("metricKey and event must not be null");
        }
        LinkedList<AnomalyEvent> events = eventsByMetricKey.computeIfAbsent(metricKey, k -> new LinkedList<>());

        for (int i = 0; i < events.size(); i++) {
            if (events.get(i).getEventId().equals(event.getEventId())) {
                events.set(i, event.deepCopy());
                evictOldIfNeeded(events);
                return;
            }
        }

        events.addFirst(event.deepCopy());
        evictOldIfNeeded(events);
    }

    private void evictOldIfNeeded(LinkedList<AnomalyEvent> events) {
        while (events.size() > maxEventsPerMetric) {
            events.removeLast();
        }
    }

    @Override
    public Optional<AnomalyEvent> findLatestByMetricKey(String metricKey) {
        LinkedList<AnomalyEvent> events = eventsByMetricKey.get(metricKey);
        if (events == null || events.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(events.getFirst().deepCopy());
    }

    @Override
    public Optional<AnomalyEvent> findActiveByMetricKey(String metricKey) {
        LinkedList<AnomalyEvent> events = eventsByMetricKey.get(metricKey);
        if (events == null) {
            return Optional.empty();
        }
        return events.stream()
                .filter(e -> e.getState().isActive())
                .max(Comparator.comparingLong(AnomalyEvent::getLastObservedTime))
                .map(AnomalyEvent::deepCopy);
    }

    @Override
    public Optional<AnomalyEvent> findClosedForRecurrence(String metricKey, long timestamp, long windowMs) {
        LinkedList<AnomalyEvent> events = eventsByMetricKey.get(metricKey);
        if (events == null) {
            return Optional.empty();
        }
        long windowStart = timestamp - windowMs;
        return events.stream()
                .filter(e -> {
                    AnomalyLifecycleState state = e.getState();
                    if (state == AnomalyLifecycleState.CLOSED || state == AnomalyLifecycleState.RECOVERED) {
                        long referenceTime = e.getRecoveredTime() > 0 ? e.getRecoveredTime() : e.getLastStateChangeTime();
                        return referenceTime >= windowStart && referenceTime <= timestamp;
                    }
                    return false;
                })
                .max(Comparator.comparingLong(e -> e.getRecoveredTime() > 0 ? e.getRecoveredTime() : e.getLastStateChangeTime()))
                .map(AnomalyEvent::deepCopy);
    }

    @Override
    public Collection<AnomalyEvent> findAllByMetricKey(String metricKey) {
        LinkedList<AnomalyEvent> events = eventsByMetricKey.get(metricKey);
        if (events == null) {
            return new ArrayList<>();
        }
        List<AnomalyEvent> copies = new ArrayList<>();
        for (AnomalyEvent event : events) {
            copies.add(event.deepCopy());
        }
        return copies;
    }

    @Override
    public void delete(String metricKey, String eventId) {
        LinkedList<AnomalyEvent> events = eventsByMetricKey.get(metricKey);
        if (events == null) {
            return;
        }
        events.removeIf(e -> e.getEventId().equals(eventId));
    }

    @Override
    public void clear() {
        eventsByMetricKey.clear();
    }
}
