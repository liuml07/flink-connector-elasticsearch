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

import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.connector.base.sink.throwable.FatalExceptionClassifier;
import org.apache.flink.connector.base.sink.writer.AsyncSinkWriter;
import org.apache.flink.connector.base.sink.writer.BufferedRequestState;
import org.apache.flink.connector.base.sink.writer.ElementConverter;
import org.apache.flink.connector.base.sink.writer.ResultHandler;
import org.apache.flink.connector.base.sink.writer.config.AsyncSinkWriterConfiguration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.groups.SinkWriterMetricGroup;
import org.apache.flink.util.FlinkRuntimeException;

import co.elastic.clients.elasticsearch.ElasticsearchAsyncClient;
import co.elastic.clients.elasticsearch.core.BulkRequest;
import co.elastic.clients.elasticsearch.core.BulkResponse;
import co.elastic.clients.elasticsearch.core.bulk.BulkOperation;
import co.elastic.clients.elasticsearch.core.bulk.BulkResponseItem;
import co.elastic.clients.elasticsearch.core.bulk.UpdateOperation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import static org.apache.flink.util.Preconditions.checkNotNull;

/**
 * Elasticsearch8AsyncWriter Apache Flink's Async Sink Writer that submits Operations into an
 * Elasticsearch cluster.
 *
 * @param <InputT> type of Operations
 */
public class Elasticsearch8AsyncWriter<InputT> extends AsyncSinkWriter<InputT, Operation> {
    private static final Logger LOG = LoggerFactory.getLogger(Elasticsearch8AsyncWriter.class);

    /**
     * Maximum number of non-retryable bulk item failures attached to the job failure, so a batch of
     * uniformly malformed documents does not produce one exception per item.
     */
    @VisibleForTesting static final int MAX_REPORTED_ITEM_FAILURES = 10;

    private final ElasticsearchAsyncClient esClient;

    private boolean close = false;

    private final Counter numRecordsOutErrorsCounter;

    /**
     * A counter to track number of records that are returned by Elasticsearch as failed and then
     * retried by this writer.
     */
    private final Counter numRecordsSendPartialFailureCounter;

    /** A counter to track the number of bulk requests that are sent to Elasticsearch. */
    private final Counter numRequestSubmittedCounter;

    private final OperationSerializer operationSerializer;

    private static final FatalExceptionClassifier ELASTICSEARCH_FATAL_EXCEPTION_CLASSIFIER =
            FatalExceptionClassifier.createChain(
                    new FatalExceptionClassifier(
                            err ->
                                    err instanceof NoRouteToHostException
                                            || err instanceof ConnectException,
                            err ->
                                    new FlinkRuntimeException(
                                            "Could not connect to Elasticsearch cluster using the provided hosts",
                                            err)));

    public Elasticsearch8AsyncWriter(
            ElementConverter<InputT, Operation> elementConverter,
            WriterInitContext context,
            int maxBatchSize,
            int maxInFlightRequests,
            int maxBufferedRequests,
            long maxBatchSizeInBytes,
            long maxTimeInBufferMS,
            long maxRecordSizeInBytes,
            NetworkConfig networkConfig,
            Collection<BufferedRequestState<Operation>> state) {
        super(
                elementConverter,
                context,
                AsyncSinkWriterConfiguration.builder()
                        .setMaxBatchSize(maxBatchSize)
                        .setMaxBatchSizeInBytes(maxBatchSizeInBytes)
                        .setMaxInFlightRequests(maxInFlightRequests)
                        .setMaxBufferedRequests(maxBufferedRequests)
                        .setMaxTimeInBufferMS(maxTimeInBufferMS)
                        .setMaxRecordSizeInBytes(maxRecordSizeInBytes)
                        .build(),
                state);

        this.esClient = networkConfig.createEsClient();
        final SinkWriterMetricGroup metricGroup = context.metricGroup();
        checkNotNull(metricGroup);

        this.numRecordsOutErrorsCounter = metricGroup.getNumRecordsOutErrorsCounter();
        this.numRecordsSendPartialFailureCounter =
                metricGroup.counter("numRecordsSendPartialFailure");
        this.numRequestSubmittedCounter = metricGroup.counter("numRequestSubmitted");
        this.operationSerializer = new OperationSerializer();
    }

    @Override
    protected void submitRequestEntries(
            List<Operation> requestEntries, ResultHandler<Operation> resultHandler) {
        numRequestSubmittedCounter.inc();
        LOG.debug("submitRequestEntries with {} items", requestEntries.size());

        BulkRequest.Builder br = new BulkRequest.Builder();
        for (Operation operation : requestEntries) {
            br.operations(new BulkOperation(operation.getBulkOperationVariant()));
        }

        esClient.bulk(br.build())
                .whenComplete(
                        (response, error) -> {
                            if (error != null) {
                                handleFailedRequest(requestEntries, resultHandler, error);
                            } else if (response.errors()) {
                                handlePartiallyFailedRequest(
                                        requestEntries,
                                        resultHandler,
                                        response,
                                        numRecordsOutErrorsCounter,
                                        numRecordsSendPartialFailureCounter);
                            } else {
                                handleSuccessfulRequest(resultHandler, response);
                            }
                        });
    }

    private void handleFailedRequest(
            List<Operation> requestEntries,
            ResultHandler<Operation> resultHandler,
            Throwable error) {
        LOG.warn(
                "The BulkRequest of {} operation(s) has failed due to: {}",
                requestEntries.size(),
                error.getMessage());
        LOG.debug("The BulkRequest has failed", error);
        numRecordsOutErrorsCounter.inc(requestEntries.size());

        if (isRetryable(error.getCause())) {
            resultHandler.retryForEntries(requestEntries);
        }
    }

    /**
     * Completes a bulk request whose response contains failed items, either by failing the sink if
     * any failed item is not retryable or by retrying all failed items. Every failed item is
     * counted in {@code numRecordsOutErrorsCounter}; only retried items are counted in {@code
     * numRecordsSendPartialFailureCounter}.
     */
    @VisibleForTesting
    static void handlePartiallyFailedRequest(
            List<Operation> requestEntries,
            ResultHandler<Operation> resultHandler,
            BulkResponse response,
            Counter numRecordsOutErrorsCounter,
            Counter numRecordsSendPartialFailureCounter) {
        LOG.debug("The BulkRequest has failed partially. Response: {}", response);

        ArrayList<Operation> failedItemsToRetry = new ArrayList<>();
        int totalFailedItems = 0;
        int nonRetryableItems = 0;
        FlinkRuntimeException nonRetryableException = null;

        for (int i = 0; i < response.items().size(); i++) {
            BulkResponseItem responseItem = response.items().get(i);
            if (responseItem.error() != null) {
                totalFailedItems++;
                if (isOperationRetryable(responseItem.status(), requestEntries.get(i))) {
                    failedItemsToRetry.add(requestEntries.get(i));
                } else {
                    nonRetryableItems++;
                    LOG.debug("Non-retryable Elasticsearch bulk item: {}", responseItem);
                    if (nonRetryableItems > MAX_REPORTED_ITEM_FAILURES) {
                        continue;
                    }
                    FlinkRuntimeException itemFailure =
                            new FlinkRuntimeException(
                                    String.format(
                                            "Elasticsearch bulk item failed: status=%d, type=%s, index=%s, id=%s, reason=%s",
                                            responseItem.status(),
                                            responseItem.error().type(),
                                            responseItem.index(),
                                            responseItem.id(),
                                            responseItem.error().reason()));
                    if (nonRetryableException == null) {
                        nonRetryableException = itemFailure;
                    } else {
                        nonRetryableException.addSuppressed(itemFailure);
                    }
                }
            }
        }

        numRecordsOutErrorsCounter.inc(totalFailedItems);
        LOG.info(
                "The BulkRequest with {} operation(s) has {} failure(s), {} retryable. It took {}ms",
                requestEntries.size(),
                totalFailedItems,
                failedItemsToRetry.size(),
                response.took());

        if (nonRetryableException != null) {
            if (nonRetryableItems > MAX_REPORTED_ITEM_FAILURES) {
                nonRetryableException.addSuppressed(
                        new FlinkRuntimeException(
                                String.format(
                                        "%d more non-retryable Elasticsearch bulk item failure(s) omitted",
                                        nonRetryableItems - MAX_REPORTED_ITEM_FAILURES)));
            }
            resultHandler.completeExceptionally(nonRetryableException);
        } else {
            numRecordsSendPartialFailureCounter.inc(failedItemsToRetry.size());
            resultHandler.retryForEntries(failedItemsToRetry);
        }
    }

    private void handleSuccessfulRequest(
            ResultHandler<Operation> resultHandler, BulkResponse response) {
        LOG.debug(
                "The BulkRequest of {} operation(s) completed successfully. It took {}ms",
                response.items().size(),
                response.took());
        resultHandler.complete();
    }

    private boolean isRetryable(Throwable error) {
        return !ELASTICSEARCH_FATAL_EXCEPTION_CLASSIFIER.isFatal(error, getFatalExceptionCons());
    }

    /**
     * Returns whether a failed bulk item can succeed if it is sent again. Transient failures (408,
     * 429, 502, 503 and 504) and update conflicts without a sequence-number precondition are
     * retried. Other statuses, including 500, are not: Elasticsearch also reports deterministic
     * errors such as an ingest pipeline {@code fail} processor as 500. A transient 500, for example
     * a node that stays unavailable for longer than the bulk timeout, fails the job, which then
     * recovers through its restart strategy.
     */
    @VisibleForTesting
    static boolean isOperationRetryable(int status, Operation operation) {
        switch (status) {
            case 408: // Request Timeout
            case 429: // Too Many Requests, e.g. a rejected execution or a tripped circuit breaker
            case 502: // Bad Gateway
            case 503: // Service Unavailable, e.g. an unavailable primary shard
            case 504: // Gateway Timeout
                return true;
            case 409: // Conflict
                return isUnconditionalUpdate(operation);
            default:
                return false;
        }
    }

    /**
     * Only an update without {@code if_seq_no} can succeed after a version conflict, because it is
     * applied to whatever version of the document is current. Index, create and delete operations
     * conflict because of a sequence number, an external version or an existing document, which a
     * retry does not change.
     */
    private static boolean isUnconditionalUpdate(Operation operation) {
        return operation.getBulkOperationVariant() instanceof UpdateOperation
                && ((UpdateOperation<?, ?>) operation.getBulkOperationVariant()).ifSeqNo() == null;
    }

    @Override
    protected long getSizeInBytes(Operation requestEntry) {
        return operationSerializer.size(requestEntry);
    }

    @Override
    public void close() {
        if (!close) {
            close = true;
            try {
                if (esClient != null && esClient._transport() != null) {
                    esClient._transport().close();
                }
            } catch (IOException e) {
                LOG.warn("Failed to close Elasticsearch transport during sink close", e);
            }
        }
    }
}
