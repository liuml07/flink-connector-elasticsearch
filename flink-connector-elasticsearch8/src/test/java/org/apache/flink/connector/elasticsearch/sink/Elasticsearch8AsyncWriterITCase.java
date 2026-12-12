/*
 *
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */

package org.apache.flink.connector.elasticsearch.sink;

import org.apache.flink.api.connector.sink2.StatefulSinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.connector.base.sink.writer.ResultHandler;
import org.apache.flink.connector.base.sink.writer.TestSinkInitContext;
import org.apache.flink.metrics.Gauge;

import co.elastic.clients.elasticsearch.core.bulk.IndexOperation;
import co.elastic.clients.elasticsearch.core.bulk.UpdateOperation;
import org.apache.http.HttpHost;
import org.elasticsearch.client.Request;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Integration tests for {@link Elasticsearch8AsyncWriter}. */
public class Elasticsearch8AsyncWriterITCase extends ElasticsearchSinkBaseITCase {
    private TestSinkInitContext context;

    private CountDownLatch latch;
    private final AtomicInteger retryRequests = new AtomicInteger();
    private final AtomicReference<Exception> failure = new AtomicReference<>();

    @BeforeEach
    void setUp() {
        this.context = new TestSinkInitContext();
        this.latch = new CountDownLatch(1);
    }

    @TestTemplate
    @Timeout(5)
    public void testBulkOnFlush() throws IOException, InterruptedException {
        String index = "test-bulk-on-flush";
        int maxBatchSize = 2;

        try (final Elasticsearch8AsyncWriter<DummyData> writer =
                createWriter(index, maxBatchSize)) {
            writer.write(new DummyData("test-1", "test-1"), null);
            writer.write(new DummyData("test-2", "test-2"), null);

            writer.flush(false);
            assertIdsAreWritten(index, new String[] {"test-1", "test-2"});

            writer.write(new DummyData("3", "test-3"), null);

            writer.flush(true);
            assertIdsAreWritten(index, new String[] {"test-3"});
        }
    }

    @TestTemplate
    @Timeout(5)
    public void testBulkOnBufferTimeFlush() throws Exception {
        String index = "test-bulk-on-time-in-buffer";
        int maxBatchSize = 3;
        this.latch = new CountDownLatch(2);

        try (final Elasticsearch8AsyncWriter<DummyData> writer =
                createWriter(index, maxBatchSize)) {
            writer.write(new DummyData("test-1", "test-1"), null);
            writer.flush(true);

            assertIdsAreWritten(index, new String[] {"test-1"});

            writer.write(new DummyData("test-2", "test-2"), null);
            writer.write(new DummyData("test-3", "test-3"), null);

            assertIdsAreNotWritten(index, new String[] {"test-2", "test-3"});
            context.getTestProcessingTimeService().advance(6000L);

            await();
        }

        assertIdsAreWritten(index, new String[] {"test-2", "test-3"});
    }

    @TestTemplate
    @Timeout(5)
    public void testBytesSentMetric() throws Exception {
        String index = "test-bytes-sent-metrics";
        int maxBatchSize = 3;

        try (final Elasticsearch8AsyncWriter<DummyData> writer =
                createWriter(index, maxBatchSize)) {
            assertThat(context.getNumBytesOutCounter().getCount()).isEqualTo(0);

            writer.write(new DummyData("test-1", "test-1"), null);
            writer.write(new DummyData("test-2", "test-2"), null);
            writer.write(new DummyData("test-3", "test-3"), null);

            await();
        }

        assertThat(context.getNumBytesOutCounter().getCount()).isGreaterThan(0);
        assertIdsAreWritten(index, new String[] {"test-1", "test-2", "test-3"});
    }

    @TestTemplate
    @Timeout(5)
    public void testRecordsSentMetric() throws Exception {
        String index = "test-records-sent-metric";
        int maxBatchSize = 3;

        try (final Elasticsearch8AsyncWriter<DummyData> writer =
                createWriter(index, maxBatchSize)) {
            assertThat(context.getNumRecordsOutCounter().getCount()).isEqualTo(0);

            writer.write(new DummyData("test-1", "test-1"), null);
            writer.write(new DummyData("test-2", "test-2"), null);
            writer.write(new DummyData("test-3", "test-3"), null);

            await();
        }

        assertThat(context.getNumRecordsOutCounter().getCount()).isEqualTo(3);
        assertIdsAreWritten(index, new String[] {"test-1", "test-2", "test-3"});
    }

    @TestTemplate
    @Timeout(5)
    public void testSendTimeMetric() throws Exception {
        String index = "test-send-time-metric";
        int maxBatchSize = 3;

        try (final Elasticsearch8AsyncWriter<DummyData> writer =
                createWriter(index, maxBatchSize)) {
            final Optional<Gauge<Long>> currentSendTime = context.getCurrentSendTimeGauge();

            writer.write(new DummyData("test-1", "test-1"), null);
            writer.write(new DummyData("test-2", "test-2"), null);
            writer.write(new DummyData("test-3", "test-3"), null);

            await();

            assertThat(currentSendTime).isPresent();
            assertThat(currentSendTime.get().getValue()).isGreaterThan(0L);
        }

        assertIdsAreWritten(index, new String[] {"test-1", "test-2", "test-3"});
    }

    @TestTemplate
    @Timeout(5)
    public void testFailFastUponNonRetryableVersionConflict() throws Exception {
        String index = "test-fail-fast-version-conflict";
        int maxBatchSize = 3;

        // First create a document to enable version conflict
        try (final Elasticsearch8AsyncWriter<DummyData> setupWriter = createWriter(index, 1)) {
            setupWriter.write(new DummyData("test-3", "test-3"), null);
            await();
        }
        this.latch = new CountDownLatch(1);

        // Create converter that triggers 409 version conflict for test-3
        Elasticsearch8AsyncSinkBuilder.OperationConverter<DummyData> conflictConverter =
                new Elasticsearch8AsyncSinkBuilder.OperationConverter<>(
                        (element, ctx) -> {
                            if (element.getId().equals("test-3")) {
                                // A stale sequence number causes a 409 that a retry cannot fix.
                                return new IndexOperation.Builder<>()
                                        .id(element.getId())
                                        .index(index)
                                        .document(element)
                                        .ifSeqNo(999L) // Wrong sequence number
                                        .ifPrimaryTerm(1L)
                                        .build();
                            } else {
                                return new IndexOperation.Builder<>()
                                        .id(element.getId())
                                        .index(index)
                                        .document(element)
                                        .build();
                            }
                        });

        try (final Elasticsearch8AsyncWriter<DummyData> writer =
                createWriter(maxBatchSize, conflictConverter)) {
            writer.write(new DummyData("test-1", "test-1"), null);
            writer.write(new DummyData("test-2", "test-2"), null);
            writer.write(new DummyData("test-3", "version-conflict"), null);
            await();
            // The failure is thrown from the writer when the mailbox runs.
            assertThatThrownBy(() -> writer.flush(false)).isSameAs(failure.get());
        }

        assertThat(context.metricGroup().getNumRecordsOutErrorsCounter().getCount()).isEqualTo(1);
        assertThat(retryRequests).hasValue(0);
        assertThat(failure.get())
                .hasMessageStartingWith(
                        "Elasticsearch bulk item failed: status=409,"
                                + " type=version_conflict_engine_exception, index="
                                + index
                                + ", id=test-3, reason=[test-3]: version conflict");
        assertThat(failure.get().getSuppressed()).isEmpty();
        assertIdsAreWritten(index, new String[] {"test-1", "test-2"});
    }

    @TestTemplate
    @Timeout(5)
    public void testFailFastUponPartiallyFailedBulk() throws Exception {
        String index = "test-fail-fast-partially-failed-bulk";
        int maxBatchSize = 3;

        // Two updates without upsert fail with 404, separated by a successful update.
        Elasticsearch8AsyncSinkBuilder.OperationConverter<DummyData> elementConverter =
                new Elasticsearch8AsyncSinkBuilder.OperationConverter<>(
                        (element, ctx) ->
                                new UpdateOperation.Builder<>()
                                        .id(element.getId())
                                        .index(index)
                                        .action(
                                                ac ->
                                                        ac.doc(element)
                                                                .docAsUpsert(
                                                                        element.getId()
                                                                                .equals("test-2")))
                                        .build());

        try (final Elasticsearch8AsyncWriter<DummyData> writer =
                createWriter(maxBatchSize, elementConverter)) {
            writer.write(new DummyData("test-1", "test-1-updated"), null);
            writer.write(new DummyData("test-2", "test-2-updated"), null);
            writer.write(new DummyData("test-3", "test-3-updated"), null);
            await();
            // The failure is thrown from the writer when the mailbox runs.
            assertThatThrownBy(() -> writer.flush(false)).isSameAs(failure.get());
        }

        assertThat(context.metricGroup().getNumRecordsOutErrorsCounter().getCount()).isEqualTo(2);
        assertThat(retryRequests).hasValue(0);
        assertThat(failure.get())
                .hasMessage(
                        "Elasticsearch bulk item failed: status=404,"
                                + " type=document_missing_exception, index="
                                + index
                                + ", id=test-1, reason=[test-1]: document missing");
        assertThat(failure.get().getSuppressed()).hasSize(1);
        assertThat(failure.get().getSuppressed()[0])
                .hasMessage(
                        "Elasticsearch bulk item failed: status=404,"
                                + " type=document_missing_exception, index="
                                + index
                                + ", id=test-3, reason=[test-3]: document missing");
        assertIdsAreWritten(index, new String[] {"test-2"});
        assertIdsAreNotWritten(index, new String[] {"test-1", "test-3"});
    }

    @TestTemplate
    @Timeout(5)
    public void testFailFastUponIngestPipelineFailure() throws Exception {
        String index = "test-fail-fast-ingest-pipeline-failure";
        String pipeline = "test-fail-pipeline";
        Request putPipeline = new Request("PUT", "/_ingest/pipeline/" + pipeline);
        putPipeline.setJsonEntity(
                "{\"processors\": [{\"fail\": {\"message\": \"rejected by test pipeline\"}}]}");
        client.performRequest(putPipeline);

        // A fail processor rejects test-2 with a 500, which a retry would not change.
        Elasticsearch8AsyncSinkBuilder.OperationConverter<DummyData> elementConverter =
                new Elasticsearch8AsyncSinkBuilder.OperationConverter<>(
                        (element, ctx) ->
                                new IndexOperation.Builder<>()
                                        .id(element.getId())
                                        .index(index)
                                        .document(element)
                                        .pipeline(
                                                element.getId().equals("test-2") ? pipeline : null)
                                        .build());

        try (final Elasticsearch8AsyncWriter<DummyData> writer =
                createWriter(2, elementConverter)) {
            writer.write(new DummyData("test-1", "test-1"), null);
            writer.write(new DummyData("test-2", "test-2"), null);
            await();
            // The failure is thrown from the writer when the mailbox runs.
            assertThatThrownBy(() -> writer.flush(false)).isSameAs(failure.get());
        }

        assertThat(context.metricGroup().getNumRecordsOutErrorsCounter().getCount()).isEqualTo(1);
        assertThat(retryRequests).hasValue(0);
        assertThat(failure.get())
                .hasMessage(
                        "Elasticsearch bulk item failed: status=500,"
                                + " type=fail_processor_exception, index="
                                + index
                                + ", id=test-2, reason=rejected by test pipeline");
        assertThat(failure.get().getSuppressed()).isEmpty();
        assertIdsAreWritten(index, new String[] {"test-1"});
        assertIdsAreNotWritten(index, new String[] {"test-2"});
    }

    private Elasticsearch8AsyncWriter<DummyData> createWriter(String index, int maxBatchSize)
            throws IOException {
        return createWriter(
                maxBatchSize,
                new Elasticsearch8AsyncSinkBuilder.OperationConverter<>(
                        getElementConverterForDummyData(index)));
    }

    private NetworkConfig createNetworkConfig() {
        final List<HttpHost> esHost = Collections.singletonList(getHost());
        return secure
                ? new NetworkConfig(
                        esHost,
                        ES_CLUSTER_USERNAME,
                        ES_CLUSTER_PASSWORD,
                        null,
                        null,
                        null,
                        null,
                        null,
                        () -> ES_CONTAINER_SECURE.createSslContextFromCa(),
                        null)
                : new NetworkConfig(esHost, null, null, null, null, null, null, null, null, null);
    }

    private Elasticsearch8AsyncWriter<DummyData> createWriter(
            int maxBatchSize,
            Elasticsearch8AsyncSinkBuilder.OperationConverter<DummyData> elementConverter)
            throws IOException {

        Elasticsearch8AsyncSink<DummyData> sink =
                new Elasticsearch8AsyncSink<DummyData>(
                        elementConverter,
                        maxBatchSize,
                        50,
                        10_000,
                        5 * 1024 * 1024,
                        5000,
                        1024 * 1024,
                        createNetworkConfig()) {
                    @Override
                    public StatefulSinkWriter createWriter(WriterInitContext context) {
                        return new Elasticsearch8AsyncWriter<DummyData>(
                                getElementConverter(),
                                context,
                                maxBatchSize,
                                getMaxInFlightRequests(),
                                getMaxBufferedRequests(),
                                getMaxBatchSizeInBytes(),
                                getMaxTimeInBufferMS(),
                                getMaxRecordSizeInBytes(),
                                networkConfig,
                                Collections.emptyList()) {
                            @Override
                            protected void submitRequestEntries(
                                    List<Operation> requestEntries,
                                    ResultHandler<Operation> resultHandler) {
                                ResultHandler<Operation> wrappedHandler =
                                        new ResultHandler<Operation>() {
                                            @Override
                                            public void complete() {
                                                resultHandler.complete();
                                                signal();
                                            }

                                            @Override
                                            public void completeExceptionally(Exception e) {
                                                resultHandler.completeExceptionally(e);
                                                failure.set(e);
                                                signal();
                                            }

                                            @Override
                                            public void retryForEntries(List<Operation> list) {
                                                retryRequests.incrementAndGet();
                                                resultHandler.retryForEntries(list);
                                                signal();
                                            }
                                        };
                                super.submitRequestEntries(requestEntries, wrappedHandler);
                            }
                        };
                    }
                };

        return (Elasticsearch8AsyncWriter<DummyData>) sink.createWriter(context);
    }

    private void signal() {
        latch.countDown();
    }

    private void await() throws InterruptedException {
        latch.await();
    }
}
