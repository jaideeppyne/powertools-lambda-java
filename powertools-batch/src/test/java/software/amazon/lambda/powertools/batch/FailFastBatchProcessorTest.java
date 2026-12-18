/*
 * Copyright 2023 Amazon.com, Inc. or its affiliates.
 * Licensed under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *     http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 */

package software.amazon.lambda.powertools.batch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

import org.junit.jupiter.params.ParameterizedTest;

import com.amazonaws.services.lambda.runtime.events.DynamodbEvent;
import com.amazonaws.services.lambda.runtime.events.KinesisEvent;
import com.amazonaws.services.lambda.runtime.events.SQSBatchResponse;
import com.amazonaws.services.lambda.runtime.events.SQSEvent;
import com.amazonaws.services.lambda.runtime.events.StreamsEventResponse;
import com.amazonaws.services.lambda.runtime.tests.annotations.Event;

import software.amazon.lambda.powertools.batch.handler.BatchMessageHandler;

class FailFastBatchProcessorTest {
    @ParameterizedTest
    @Event(value = "dynamo_event.json", type = DynamodbEvent.class)
    void dynamoDbStopsAfterFirstFailure(DynamodbEvent event) {
        var records = event.getRecords();
        var called = new ArrayList<DynamodbEvent.DynamodbStreamRecord>();
        var successes = new ArrayList<DynamodbEvent.DynamodbStreamRecord>();
        var failures = new ArrayList<DynamodbEvent.DynamodbStreamRecord>();
        var handler = new BatchMessageHandlerBuilder()
                .withDynamoDbBatchHandler()
                .withFailFast()
                .withSuccessHandler(successes::add)
                .withFailureHandler((record, error) -> failures.add(record))
                .buildWithRawMessageHandler(record -> record(called, record, records.get(1)));
        assertThat(handler.processBatch(event, null).getBatchItemFailures())
                .extracting(StreamsEventResponse.BatchItemFailure::getItemIdentifier)
                .containsExactly(records.get(1).getDynamodb().getSequenceNumber(),
                        records.get(2).getDynamodb().getSequenceNumber());
        assertThat(called).containsExactly(records.get(0), records.get(1));
        assertThat(successes).containsExactly(records.get(0));
        assertThat(failures).containsExactly(records.get(1));
        assertParallelRejected(handler, event);
    }

    @ParameterizedTest
    @Event(value = "kinesis_event.json", type = KinesisEvent.class)
    void kinesisReportsSkippedSequenceNumbers(KinesisEvent event) {
        var records = event.getRecords();
        var called = new ArrayList<KinesisEvent.KinesisEventRecord>();
        var handler = new BatchMessageHandlerBuilder()
                .withKinesisBatchHandler()
                .withFailFast()
                .buildWithRawMessageHandler(record -> record(called, record, records.get(0)));
        assertThat(handler.processBatch(event, null).getBatchItemFailures())
                .extracting(StreamsEventResponse.BatchItemFailure::getItemIdentifier)
                .containsExactly(records.get(0).getKinesis().getSequenceNumber(),
                        records.get(1).getKinesis().getSequenceNumber());
        assertThat(called).containsExactly(records.get(0));
        assertParallelRejected(handler, event);
    }

    @ParameterizedTest
    @Event(value = "sqs_event.json", type = SQSEvent.class)
    void standardSqsOptInDoesNotChangeExistingHandlers(SQSEvent event) {
        var records = event.getRecords();
        var called = new ArrayList<SQSEvent.SQSMessage>();
        Consumer<SQSEvent.SQSMessage> process = message -> record(called, message, records.get(0));
        var builder = new BatchMessageHandlerBuilder().withSqsBatchHandler();
        var defaultHandler = builder.buildWithRawMessageHandler(process);
        var failFastHandler = builder.withFailFast().buildWithRawMessageHandler(process);
        assertThat(failFastHandler.processBatch(event, null).getBatchItemFailures())
                .extracting(SQSBatchResponse.BatchItemFailure::getItemIdentifier)
                .containsExactlyElementsOf(records.stream().map(SQSEvent.SQSMessage::getMessageId).toList());
        assertThat(called).containsExactly(records.get(0));
        assertParallelRejected(failFastHandler, event);

        called.clear();
        assertThat(defaultHandler.processBatch(event, null).getBatchItemFailures())
                .extracting(SQSBatchResponse.BatchItemFailure::getItemIdentifier)
                .containsExactly(records.get(0).getMessageId());
        assertThat(called).containsExactlyElementsOf(records);
    }

    private static <T> void record(List<T> called, T record, T failedRecord) {
        called.add(record);
        if (record == failedRecord) {
            throw new IllegalStateException("test failure");
        }
    }

    private static <E, R> void assertParallelRejected(BatchMessageHandler<E, R> handler, E event) {
        assertThatThrownBy(() -> handler.processBatchInParallel(event, null))
                .isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("Fail fast");
        assertThatThrownBy(() -> handler.processBatchInParallel(event, null, Runnable::run))
                .isInstanceOf(UnsupportedOperationException.class).hasMessageContaining("Fail fast");
    }
}
