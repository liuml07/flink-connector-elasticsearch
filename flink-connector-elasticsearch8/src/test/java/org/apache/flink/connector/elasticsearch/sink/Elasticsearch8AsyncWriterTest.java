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

import org.apache.flink.connector.base.sink.writer.ResultHandler;
import org.apache.flink.metrics.SimpleCounter;

import co.elastic.clients.elasticsearch._types.ErrorCause;
import co.elastic.clients.elasticsearch.core.BulkResponse;
import co.elastic.clients.elasticsearch.core.bulk.BulkResponseItem;
import co.elastic.clients.elasticsearch.core.bulk.CreateOperation;
import co.elastic.clients.elasticsearch.core.bulk.DeleteOperation;
import co.elastic.clients.elasticsearch.core.bulk.IndexOperation;
import co.elastic.clients.elasticsearch.core.bulk.OperationType;
import co.elastic.clients.elasticsearch.core.bulk.UpdateOperation;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests item-level retry decisions without requiring an Elasticsearch cluster. */
class Elasticsearch8AsyncWriterTest {

    @ParameterizedTest
    @ValueSource(ints = {408, 429, 502, 503, 504})
    void testTransientStatusesAreRetried(int status) {
        assertThat(Elasticsearch8AsyncWriter.isOperationRetryable(status, indexOperation()))
                .isTrue();
    }

    @ParameterizedTest
    @ValueSource(ints = {400, 403, 404, 409, 500, 501, 507})
    void testOtherStatusesAreNotRetried(int status) {
        assertThat(Elasticsearch8AsyncWriter.isOperationRetryable(status, indexOperation()))
                .isFalse();
    }

    @Test
    void testOnlyUnconditionalUpdateConflictsAreRetried() {
        Operation create =
                new Operation(
                        new CreateOperation.Builder<String>()
                                .index("test")
                                .id("id")
                                .document("value")
                                .build());
        Operation delete =
                new Operation(new DeleteOperation.Builder().index("test").id("id").build());
        Operation update =
                new Operation(
                        new UpdateOperation.Builder<String, String>()
                                .index("test")
                                .id("id")
                                .action(a -> a.doc("value"))
                                .build());
        Operation conditionalUpdate =
                new Operation(
                        new UpdateOperation.Builder<String, String>()
                                .index("test")
                                .id("id")
                                .ifSeqNo(42L)
                                .ifPrimaryTerm(1L)
                                .action(a -> a.doc("value"))
                                .build());

        assertThat(Elasticsearch8AsyncWriter.isOperationRetryable(409, create)).isFalse();
        assertThat(Elasticsearch8AsyncWriter.isOperationRetryable(409, delete)).isFalse();
        assertThat(Elasticsearch8AsyncWriter.isOperationRetryable(409, update)).isTrue();
        assertThat(Elasticsearch8AsyncWriter.isOperationRetryable(409, conditionalUpdate))
                .isFalse();
    }

    @Test
    void testAllNonRetryableItemsAreCountedAndReported() {
        Operation first = indexOperation();
        Operation success = indexOperation();
        Operation last = indexOperation();
        Operation transientFailure = indexOperation();
        RecordingResultHandler handler = new RecordingResultHandler();
        SimpleCounter errors = new SimpleCounter();
        SimpleCounter retries = new SimpleCounter();
        BulkResponse response =
                BulkResponse.of(
                        b ->
                                b.errors(true)
                                        .took(1)
                                        .items(failedItem(404, "first"))
                                        .items(successfulItem("success"))
                                        .items(failedItem(500, "last"))
                                        .items(failedItem(429, "transient")));

        Elasticsearch8AsyncWriter.handlePartiallyFailedRequest(
                Arrays.asList(first, success, last, transientFailure),
                handler,
                response,
                errors,
                retries);

        assertThat(errors.getCount()).isEqualTo(3);
        assertThat(retries.getCount()).isZero();
        assertThat(handler.retryEntries).isNull();
        assertThat(handler.failure)
                .hasMessage(
                        "Elasticsearch bulk item failed: status=404, type=test_error,"
                                + " index=test, id=first, reason=invalid");
        assertThat(handler.failure.getSuppressed())
                .extracting(Throwable::getMessage)
                .containsExactly(
                        "Elasticsearch bulk item failed: status=500, type=test_error,"
                                + " index=test, id=last, reason=invalid");
    }

    @Test
    void testReportedNonRetryableItemsAreCapped() {
        int failedItems = Elasticsearch8AsyncWriter.MAX_REPORTED_ITEM_FAILURES + 5;
        RecordingResultHandler handler = new RecordingResultHandler();
        SimpleCounter errors = new SimpleCounter();
        SimpleCounter retries = new SimpleCounter();

        failNonRetryableItems(failedItems, handler, errors, retries);

        List<String> expectedSuppressed = new ArrayList<>();
        for (int i = 1; i < Elasticsearch8AsyncWriter.MAX_REPORTED_ITEM_FAILURES; i++) {
            expectedSuppressed.add(itemFailureMessage("id-" + i));
        }
        expectedSuppressed.add("5 more non-retryable Elasticsearch bulk item failure(s) omitted");
        assertThat(errors.getCount()).isEqualTo(failedItems);
        assertThat(retries.getCount()).isZero();
        assertThat(handler.failure).hasMessage(itemFailureMessage("id-0"));
        assertThat(handler.failure.getSuppressed())
                .extracting(Throwable::getMessage)
                .containsExactlyElementsOf(expectedSuppressed);
    }

    @Test
    void testNothingIsOmittedUpToTheCap() {
        int failedItems = Elasticsearch8AsyncWriter.MAX_REPORTED_ITEM_FAILURES;
        RecordingResultHandler handler = new RecordingResultHandler();
        SimpleCounter errors = new SimpleCounter();

        failNonRetryableItems(failedItems, handler, errors, new SimpleCounter());

        List<String> expectedSuppressed = new ArrayList<>();
        for (int i = 1; i < failedItems; i++) {
            expectedSuppressed.add(itemFailureMessage("id-" + i));
        }
        assertThat(errors.getCount()).isEqualTo(failedItems);
        assertThat(handler.failure).hasMessage(itemFailureMessage("id-0"));
        assertThat(handler.failure.getSuppressed())
                .extracting(Throwable::getMessage)
                .containsExactlyElementsOf(expectedSuppressed);
    }

    @Test
    void testOnlyTransientItemsAreRetried() {
        Operation first = indexOperation();
        Operation success = indexOperation();
        Operation last = indexOperation();
        RecordingResultHandler handler = new RecordingResultHandler();
        SimpleCounter errors = new SimpleCounter();
        SimpleCounter retries = new SimpleCounter();
        BulkResponse response =
                BulkResponse.of(
                        b ->
                                b.errors(true)
                                        .took(1)
                                        .items(failedItem(429, "first"))
                                        .items(successfulItem("success"))
                                        .items(failedItem(503, "last")));

        Elasticsearch8AsyncWriter.handlePartiallyFailedRequest(
                Arrays.asList(first, success, last), handler, response, errors, retries);

        assertThat(errors.getCount()).isEqualTo(2);
        assertThat(retries.getCount()).isEqualTo(2);
        assertThat(handler.failure).isNull();
        assertThat(handler.retryEntries).containsExactly(first, last);
    }

    private static void failNonRetryableItems(
            int failedItems,
            RecordingResultHandler handler,
            SimpleCounter errors,
            SimpleCounter retries) {
        List<Operation> operations = new ArrayList<>();
        BulkResponse.Builder response = new BulkResponse.Builder().errors(true).took(1);
        for (int i = 0; i < failedItems; i++) {
            operations.add(indexOperation());
            response.items(failedItem(400, "id-" + i));
        }
        Elasticsearch8AsyncWriter.handlePartiallyFailedRequest(
                operations, handler, response.build(), errors, retries);
    }

    private static String itemFailureMessage(String id) {
        return "Elasticsearch bulk item failed: status=400, type=test_error, index=test, id="
                + id
                + ", reason=invalid";
    }

    private static BulkResponseItem failedItem(int status, String id) {
        return BulkResponseItem.of(
                b ->
                        b.operationType(OperationType.Index)
                                .index("test")
                                .id(id)
                                .status(status)
                                .error(ErrorCause.of(e -> e.type("test_error").reason("invalid"))));
    }

    private static BulkResponseItem successfulItem(String id) {
        return BulkResponseItem.of(
                b -> b.operationType(OperationType.Index).index("test").id(id).status(200));
    }

    private static Operation indexOperation() {
        return new Operation(
                new IndexOperation.Builder<String>()
                        .index("test")
                        .id("id")
                        .document("value")
                        .build());
    }

    /** Records how a request was completed and fails if it is completed more than once. */
    private static class RecordingResultHandler implements ResultHandler<Operation> {
        private boolean completed;
        private Exception failure;
        private List<Operation> retryEntries;

        @Override
        public void complete() {
            throw new AssertionError("A partially failed request must not complete successfully");
        }

        @Override
        public void completeExceptionally(Exception exception) {
            markCompleted();
            failure = exception;
        }

        @Override
        public void retryForEntries(List<Operation> entries) {
            markCompleted();
            retryEntries = entries;
        }

        private void markCompleted() {
            assertThat(completed).as("The request must be completed only once").isFalse();
            completed = true;
        }
    }
}
