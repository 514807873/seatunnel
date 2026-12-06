/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.cdc.base.source.reader;

import com.alibaba.fastjson.JSONObject;
import org.apache.seatunnel.api.common.metrics.Counter;
import org.apache.seatunnel.api.event.DefaultEventProcessor;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.event.MessageDelayedEvent;
import org.apache.seatunnel.api.table.event.SchemaChangeEvent;
import org.apache.seatunnel.connectors.cdc.base.source.event.CompletedSnapshotPhaseEvent;
import org.apache.seatunnel.connectors.cdc.base.source.offset.Offset;
import org.apache.seatunnel.connectors.cdc.base.source.offset.OffsetFactory;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceRecords;
import org.apache.seatunnel.connectors.cdc.base.source.split.state.IncrementalSplitState;
import org.apache.seatunnel.connectors.cdc.base.source.split.state.SourceSplitStateBase;
import org.apache.seatunnel.connectors.cdc.base.utils.MessageDelayedEventLimiter;
import org.apache.seatunnel.connectors.cdc.debezium.DebeziumDeserializationSchema;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.RecordEmitter;

import org.apache.kafka.connect.source.SourceRecord;

import lombok.extern.slf4j.Slf4j;
import org.apache.seatunnel.shade.com.google.common.util.concurrent.RateLimiter;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

import static org.apache.seatunnel.connectors.cdc.base.source.split.wartermark.WatermarkEvent.isHighWatermarkEvent;
import static org.apache.seatunnel.connectors.cdc.base.source.split.wartermark.WatermarkEvent.isLowWatermarkEvent;
import static org.apache.seatunnel.connectors.cdc.base.source.split.wartermark.WatermarkEvent.isSchemaChangeAfterWatermarkEvent;
import static org.apache.seatunnel.connectors.cdc.base.source.split.wartermark.WatermarkEvent.isSchemaChangeBeforeWatermarkEvent;
import static org.apache.seatunnel.connectors.cdc.base.source.split.wartermark.WatermarkEvent.isWatermarkEvent;
import static org.apache.seatunnel.connectors.cdc.base.utils.ObjectUtils.sendPostRequest;
import static org.apache.seatunnel.connectors.cdc.base.utils.SourceRecordUtils.getFetchTimestamp;
import static org.apache.seatunnel.connectors.cdc.base.utils.SourceRecordUtils.getMessageTimestamp;
import static org.apache.seatunnel.connectors.cdc.base.utils.SourceRecordUtils.isDataChangeRecord;
import static org.apache.seatunnel.connectors.cdc.base.utils.SourceRecordUtils.isSchemaChangeEvent;

/**
 * The {@link RecordEmitter} implementation for {@link IncrementalSourceReader}.
 *
 * <p>The {@link RecordEmitter} buffers the snapshot records of split and call the stream reader to
 * emit records rather than emit the records directly.
 */
@Slf4j
public class IncrementalSourceRecordEmitter<T>
        implements RecordEmitter<SourceRecords, T, SourceSplitStateBase> {

    private static final String CDC_RECORD_FETCH_DELAY = "CDCRecordFetchDelay";
    private static final String CDC_RECORD_EMIT_DELAY = "CDCRecordEmitDelay";

    protected final DebeziumDeserializationSchema<T> debeziumDeserializationSchema;
    protected final OutputCollector<T> outputCollector;

    protected final OffsetFactory offsetFactory;

    protected final SourceReader.Context context;
    protected final Counter recordFetchDelay;
    protected final Counter recordEmitDelay;
    protected final EventListener eventListener;
    protected final MessageDelayedEventLimiter delayedEventLimiter =
            new MessageDelayedEventLimiter(Duration.ofSeconds(1), 0.5d);
    private final RateLimiter rateLimiter = RateLimiter.create(2.0);
    private Optional<String> flinkJobId = Optional.empty();
    private static final BlockingQueue<JSONObject> OFFSET_QUEUE = new LinkedBlockingQueue<>(1024);

    static {
        Thread reporter =
                new Thread(
                        () -> {
                            while (!Thread.currentThread().isInterrupted()) {
                                try {
                                    JSONObject param = OFFSET_QUEUE.take();
                                    String serviceUrl = System.getenv("ST_SERVICE_URL");
                                    if (serviceUrl == null || serviceUrl.isEmpty()) {
                                        continue;
                                    }
                                    sendPostRequest(
                                            serviceUrl + "/SeaTunnelJob/recordOffset",
                                            param.toString());
                                } catch (InterruptedException interrupted) {
                                    Thread.currentThread().interrupt();
                                } catch (Exception reportError) {
                                    log.warn("上报 CDC 位点失败", reportError);
                                }
                            }
                        },
                        "cdc-offset-reporter");
        reporter.setDaemon(true);
        reporter.start();
    }

    public IncrementalSourceRecordEmitter(
            DebeziumDeserializationSchema<T> debeziumDeserializationSchema,
            OffsetFactory offsetFactory,
            SourceReader.Context context) {
        this.debeziumDeserializationSchema = debeziumDeserializationSchema;
        this.outputCollector = new OutputCollector<>();
        this.offsetFactory = offsetFactory;
        this.context = context;
        this.recordFetchDelay = context.getMetricsContext().counter(CDC_RECORD_FETCH_DELAY);
        this.recordEmitDelay = context.getMetricsContext().counter(CDC_RECORD_EMIT_DELAY);
        this.eventListener = context.getEventListener();
        if (context.getEventListener() instanceof DefaultEventProcessor) {
            DefaultEventProcessor defaultEventProcessor = (DefaultEventProcessor) context.getEventListener();
            Class<? extends DefaultEventProcessor> aClass = defaultEventProcessor.getClass();
            try {
                Field field = aClass.getDeclaredField("jobId");
                field.setAccessible(true);
                Object jobid = field.get(defaultEventProcessor);
                this.flinkJobId = Optional.of(String.valueOf(jobid));
            } catch (NoSuchFieldException | IllegalAccessException e) {
                throw new RuntimeException(e);
            }
        }

    }

    @Override
    public void emitRecord(
            SourceRecords sourceRecords, Collector<T> collector, SourceSplitStateBase splitState)
            throws Exception {
        final Iterator<SourceRecord> elementIterator = sourceRecords.iterator();
        while (elementIterator.hasNext()) {
            SourceRecord next = elementIterator.next();
//            System.out.println("实时偏移量: " + next.sourceOffset());
            reportMetrics(next);
            processElement(next, collector, splitState);
            markEnterPureIncrementPhase(next, splitState);
        }
    }

    protected void reportMetrics(SourceRecord element) {
        long now = System.currentTimeMillis();
        // record the latest process time
        Long messageTimestamp = getMessageTimestamp(element);

        if (messageTimestamp != null && messageTimestamp > 0L) {
            // report fetch delay
            Long fetchTimestamp = getFetchTimestamp(element);
            if (fetchTimestamp != null) {
                long fetchDelay = fetchTimestamp - messageTimestamp;
                recordFetchDelay.set(fetchDelay > 0 ? fetchDelay : 0);
            }
            // report emit delay
            long emitDelay = now - messageTimestamp;
            recordEmitDelay.set(emitDelay > 0 ? emitDelay : 0);

            // limit the emit event frequency
            if (delayedEventLimiter.acquire(messageTimestamp)) {
                eventListener.onEvent(new MessageDelayedEvent(emitDelay, element.toString()));
            }
        }
        enqueueOffset(element);
    }

    private void enqueueOffset(SourceRecord element) {
        JSONObject param = buildOffsetParam(element);
        if (param == null || !rateLimiter.tryAcquire()) {
            return;
        }
        if (!OFFSET_QUEUE.offer(param)) {
            OFFSET_QUEUE.poll();
            OFFSET_QUEUE.offer(param);
        }
    }

    private JSONObject buildOffsetParam(SourceRecord element) {
        Map<String, ?> sourceOffset = element.sourceOffset();
        if (sourceOffset == null || flinkJobId.isEmpty()) {
            return null;
        }
        String fileName = null;
        String position = null;
        if (sourceOffset.get("file") != null && !"".equals(sourceOffset.get("file").toString())) {
            fileName = sourceOffset.get("file").toString();
            position = sourceOffset.get("pos") == null ? null : sourceOffset.get("pos").toString();
        } else if (sourceOffset.get("commit_lsn") != null
                && !"".equals(sourceOffset.get("commit_lsn").toString())) {
            fileName = sourceOffset.get("commit_lsn").toString();
        } else if (sourceOffset.get("scn") != null && !"".equals(sourceOffset.get("scn").toString())) {
            fileName = sourceOffset.get("scn").toString();
            position =
                    sourceOffset.get("commit_scn") == null
                            ? null
                            : sourceOffset.get("commit_scn").toString();
        }
        if (fileName == null) {
            return null;
        }
        JSONObject param = new JSONObject();
        param.put("flinkJobId", flinkJobId.get());
        param.put("fileName", fileName);
        param.put("position", position);
        return param;
    }

    protected void processElement(
            SourceRecord element, Collector<T> output, SourceSplitStateBase splitState)
            throws Exception {
        if (isWatermarkEvent(element)) {
            Offset watermark = getWatermark(element);
            if (isLowWatermarkEvent(element) && splitState.isSnapshotSplitState()) {
                splitState.asSnapshotSplitState().setLowWatermark(watermark);
            }
            else if (isHighWatermarkEvent(element) && splitState.isSnapshotSplitState()) {
                splitState.asSnapshotSplitState().setHighWatermark(watermark);
            }
            else if ((isSchemaChangeBeforeWatermarkEvent(element)
                      || isSchemaChangeAfterWatermarkEvent(element))
                     && splitState.isIncrementalSplitState()) {
                emitElement(element, output);
            }
        }
        else if (isSchemaChangeEvent(element) && splitState.isIncrementalSplitState()) {
            emitElement(element, output);
        }
        else if (isDataChangeRecord(element)) {
            if (splitState.isIncrementalSplitState()) {
                Offset position = getOffsetPosition(element);
                splitState.asIncrementalSplitState().setStartupOffset(position);
            }
            emitElement(element, output);
        }
        else {
            emitElement(element, output);
        }
    }

    private void markEnterPureIncrementPhase(
            SourceRecord element, SourceSplitStateBase splitState) {
        if (splitState.isIncrementalSplitState()) {
            IncrementalSplitState incrementalSplitState = splitState.asIncrementalSplitState();
            if (incrementalSplitState.isEnterPureIncrementPhase()) {
                return;
            }
            Offset position = getOffsetPosition(element);
            if (incrementalSplitState.markEnterPureIncrementPhaseIfNeed(position)) {
                log.info(
                        "The current record position {} is after the maxSnapshotSplitsHighWatermark {}, "
                        + "mark enter pure increment phase.",
                        position,
                        incrementalSplitState.getMaxSnapshotSplitsHighWatermark());
                log.info("Clean the IncrementalSplit#completedSnapshotSplitInfos to empty.");

                CompletedSnapshotPhaseEvent completedSnapshotPhaseEvent =
                        new CompletedSnapshotPhaseEvent(incrementalSplitState.getTableIds());
                context.sendSourceEventToEnumerator(completedSnapshotPhaseEvent);
            }
        }
    }

    private Offset getWatermark(SourceRecord watermarkEvent) {
        return getOffsetPosition(watermarkEvent.sourceOffset());
    }

    public Offset getOffsetPosition(SourceRecord dataRecord) {
        return getOffsetPosition(dataRecord.sourceOffset());
    }

    public Offset getOffsetPosition(Map<String, ?> offset) {
        Map<String, String> offsetStrMap = new HashMap<>();
        for (Map.Entry<String, ?> entry : offset.entrySet()) {
            offsetStrMap.put(
                    entry.getKey(), entry.getValue() == null ? null : entry.getValue().toString());
        }
        return offsetFactory.specific(offsetStrMap);
    }

    protected void emitElement(SourceRecord element, Collector<T> output) throws Exception {
        outputCollector.output = output;
        debeziumDeserializationSchema.deserialize(element, outputCollector);
    }

    private class OutputCollector<T> implements Collector<T> {
        private Collector<T> output;

        @Override
        public void collect(T record) {
            output.collect(record);
        }

        @Override
        public void collect(SchemaChangeEvent event) {
            eventListener.onEvent(event);
            output.collect(event);
        }

        @Override
        public void markSchemaChangeBeforeCheckpoint() {
            output.markSchemaChangeBeforeCheckpoint();
        }

        @Override
        public void markSchemaChangeAfterCheckpoint() {
            output.markSchemaChangeAfterCheckpoint();
        }

        @Override
        public Object getCheckpointLock() {
            return output.getCheckpointLock();
        }
    }
}
