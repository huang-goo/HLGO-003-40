/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.lifecycle;

import java.io.Serializable;
import java.util.Collection;
import java.util.Optional;

public interface AnomalyEventStore extends Serializable {

    void save(String metricKey, AnomalyEvent event);

    Optional<AnomalyEvent> findLatestByMetricKey(String metricKey);

    Optional<AnomalyEvent> findActiveByMetricKey(String metricKey);

    Optional<AnomalyEvent> findClosedForRecurrence(String metricKey, long timestamp, long windowMs);

    Collection<AnomalyEvent> findAllByMetricKey(String metricKey);

    void delete(String metricKey, String eventId);

    void clear();
}
