/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.operators;

import com.amazonaws.services.kinesisanalytics.StreamingJob;
import com.amazonaws.services.kinesisanalytics.lifecycle.AnomalyEvent;
import com.amazonaws.services.kinesisanalytics.lifecycle.AnomalyLifecycleManager;
import com.amazonaws.services.timestream.TimestreamPoint;
import com.amazonaws.services.timestreamwrite.model.MeasureValueType;
import com.google.common.reflect.TypeToken;
import com.google.gson.Gson;
import com.google.gson.JsonElement;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@SuppressWarnings({"serial", "unchecked"})
public class AnomalyLifecycleProcessFunction extends KeyedProcessFunction<String, String, List<TimestreamPoint>>
        implements CheckpointedFunction {

    private static final Logger logger = LoggerFactory.getLogger(AnomalyLifecycleProcessFunction.class);

    private final ParameterTool parameter;

    private transient ValueState<AnomalyEvent> currentEventState;

    private transient ListState<AnomalyEvent> historyEventsState;

    private transient AnomalyLifecycleManager lifecycleManager;

    private transient StreamingJob overallAnomalyRunner1;
    private transient StreamingJob overallAnomalyRunner2;
    private transient StreamingJob overallAnomalyRunner3;

    private transient ListState<com.amazonaws.services.timestreamwrite.model.Record> checkPointedState;

    public AnomalyLifecycleProcessFunction(ParameterTool parameter) {
        this.parameter = parameter;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);

        overallAnomalyRunner1 = new StreamingJob(parameter);
        overallAnomalyRunner2 = new StreamingJob(parameter);
        overallAnomalyRunner3 = new StreamingJob(parameter);

        double anomalyThreshold = Double.parseDouble(parameter.get("AnomalyThreshold", "1.5"));
        int requiredObservationsForDetected = Integer.parseInt(parameter.get("RequiredObservationsForDetected", "3"));
        int requiredConsecutiveNormalForRecovering = Integer.parseInt(parameter.get("RequiredConsecutiveNormalForRecovering", "5"));
        int requiredConsecutiveNormalForRecovered = Integer.parseInt(parameter.get("RequiredConsecutiveNormalForRecovered", "10"));
        long recurrenceWindowMs = Long.parseLong(parameter.get("RecurrenceWindowMs", "3600000"));
        boolean backwardCompatibleMode = Boolean.parseBoolean(parameter.get("BackwardCompatibleMode", "true"));

        lifecycleManager = new AnomalyLifecycleManager(
                anomalyThreshold,
                requiredObservationsForDetected,
                requiredConsecutiveNormalForRecovering,
                requiredConsecutiveNormalForRecovered,
                recurrenceWindowMs,
                backwardCompatibleMode
        );
    }

    @Override
    public void processElement(String jsonString, Context ctx, Collector<List<TimestreamPoint>> out) throws Exception {
        HashMap<String, Object> map = new Gson().fromJson(jsonString,
                new TypeToken<HashMap<String, JsonElement>>() {
                }.getType());

        TimestreamPoint container = new TimestreamPoint();
        Map<String, String> analyzedMeasures1 = new HashMap<>(map.size());
        Map<String, String> analyzedMeasures2 = new HashMap<>(map.size());
        Map<String, String> analyzedMeasures3 = new HashMap<>(map.size());
        Map<String, String> timestreamMeasures = new HashMap<>(map.size());

        ArrayList<String> group1 = AnomalyJsonToTimestreamPayloadFn.tepMeasureVariables(
                AnomalyJsonToTimestreamPayloadFn.measureTypes.CONTINUOUS_REACTOR_FEED_STREAM6);
        ArrayList<String> group2 = AnomalyJsonToTimestreamPayloadFn.tepMeasureVariables(
                AnomalyJsonToTimestreamPayloadFn.measureTypes.CONTINUOUS_PURGE_GAS_STREAM9);
        ArrayList<String> group3 = AnomalyJsonToTimestreamPayloadFn.tepMeasureVariables(
                AnomalyJsonToTimestreamPayloadFn.measureTypes.CONTINUOUS_PRODUCT_ANALYSIS_STREAM11);

        for (Map.Entry<String, Object> entry : map.entrySet()) {
            String key = entry.getKey();
            String value = entry.getValue().toString();
            if (group1.contains(key)) {
                analyzedMeasures1.put(key, value);
            }
            if (group2.contains(key)) {
                analyzedMeasures2.put(key, value);
            }
            if (group3.contains(key)) {
                analyzedMeasures3.put(key, value);
            } else {
                timestreamMeasures.put(key, value);
            }
        }

        container.setTime(Instant.now().toEpochMilli());
        container.setTimeUnit("MILLISECONDS");
        container.addDimension("factory", "test-factory-1");

        long timestamp = container.getTime();

        Double[] measureDoubleValues1 = toDoubleArray(analyzedMeasures1);
        List<String> anomalyScore1 = overallAnomalyRunner1.run(measureDoubleValues1);
        double score1 = parseScore(anomalyScore1);
        AnomalyLifecycleManager.LifecycleProcessingResult result1 =
                lifecycleManager.process("stream6", score1, timestamp);
        timestreamMeasures.putAll(result1.toMeasureMap().entrySet().stream()
                .collect(Collectors.toMap(e -> "stream6_" + e.getKey(), e -> e.getValue())));

        timestreamMeasures.putAll(prefixKeys(analyzedMeasures1, ""));

        Double[] measureDoubleValues2 = toDoubleArray(analyzedMeasures2);
        List<String> anomalyScore2 = overallAnomalyRunner2.run(measureDoubleValues2);
        double score2 = parseScore(anomalyScore2);
        AnomalyLifecycleManager.LifecycleProcessingResult result2 =
                lifecycleManager.process("stream9", score2, timestamp);
        timestreamMeasures.putAll(result2.toMeasureMap().entrySet().stream()
                .collect(Collectors.toMap(e -> "stream9_" + e.getKey(), e -> e.getValue())));
        timestreamMeasures.putAll(prefixKeys(analyzedMeasures2, ""));

        Double[] measureDoubleValues3 = toDoubleArray(analyzedMeasures3);
        List<String> anomalyScore3 = overallAnomalyRunner3.run(measureDoubleValues3);
        double score3 = parseScore(anomalyScore3);
        AnomalyLifecycleManager.LifecycleProcessingResult result3 =
                lifecycleManager.process("stream11", score3, timestamp);
        timestreamMeasures.putAll(result3.toMeasureMap().entrySet().stream()
                .collect(Collectors.toMap(e -> "stream11_" + e.getKey(), e -> e.getValue())));
        timestreamMeasures.putAll(prefixKeys(analyzedMeasures3, ""));

        List<TimestreamPoint> points = timestreamMeasures.entrySet().stream()
                .map(measure -> new TimestreamPoint(container, measure.getKey(),
                        measure.getValue(), MeasureValueType.DOUBLE))
                .collect(Collectors.toList());

        List<TimestreamPoint> lifecyclePoints = new ArrayList<>();
        lifecyclePoints.addAll(points);
        collectLifecyclePoints(container, result1, "stream6_", lifecyclePoints);
        collectLifecyclePoints(container, result2, "stream9_", lifecyclePoints);
        collectLifecyclePoints(container, result3, "stream11_", lifecyclePoints);

        out.collect(lifecyclePoints);
    }

    private void collectLifecyclePoints(TimestreamPoint container,
                                   AnomalyLifecycleManager.LifecycleProcessingResult result,
                                   String prefix, List<TimestreamPoint> points) {
        if (!result.hasLifecycleData()) {
            return;
        }
        Map<String, String> lifecycleMeasures = new HashMap<>();
        if (result.getEvent() != null) {
            lifecycleMeasures.put(prefix + "lifecycle_state", result.getEvent().getState().name());
            lifecycleMeasures.put(prefix + "event_id", result.getEvent().getEventId());
            if (result.getEvent().getParentEventId() != null) {
                lifecycleMeasures.put(prefix + "parent_event_id", result.getEvent().getParentEventId());
            }
            if (result.getTransitionResult() != null && result.getTransitionResult().isStateChanged()) {
                lifecycleMeasures.put(prefix + "state_changed", "true");
            }
        }
        for (Map.Entry<String, String> entry : lifecycleMeasures.entrySet()) {
            points.add(new TimestreamPoint(container, entry.getKey(), entry.getValue(), MeasureValueType.VARCHAR));
        }
    }

    private Map<String, String> prefixKeys(Map<String, String> source, String prefix) {
        return source.entrySet().stream()
                .collect(Collectors.toMap(e -> prefix + e.getKey(), Map.Entry::getValue));
    }

    private Double[] toDoubleArray(Map<String, String> measures) {
        Double[] values = new Double[measures.size()];
        int i = 0;
        for (Map.Entry<String, String> entry : measures.entrySet()) {
            values[i] = Double.parseDouble(entry.getValue());
            i++;
        }
        return values;
    }

    private double parseScore(List<String> scores) {
        if (scores == null || scores.isEmpty()) {
            return 0.0;
        }
        try {
            return Double.parseDouble(scores.get(0));
        } catch (NumberFormatException e) {
            return 0.0;
        }
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        checkPointedState.clear();
    }

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
        ListStateDescriptor<com.amazonaws.services.timestreamwrite.model.Record> descriptor =
                new ListStateDescriptor<>("lifecycleRecordList",
                        com.amazonaws.services.timestreamwrite.model.Record.class);
        checkPointedState = context.getOperatorStateStore().getListState(descriptor);

        ValueStateDescriptor<AnomalyEvent> currentEventDescriptor =
                new ValueStateDescriptor<>("currentAnomalyEvent",
                        TypeInformation.of(new TypeHint<AnomalyEvent>() {}));
        currentEventState = getRuntimeContext().getState(currentEventDescriptor);

        ListStateDescriptor<AnomalyEvent> historyDescriptor =
                new ListStateDescriptor<>("historyAnomalyEvents",
                        TypeInformation.of(new TypeHint<AnomalyEvent>() {}));
        historyEventsState = getRuntimeContext().getListState(historyDescriptor);
    }
}
