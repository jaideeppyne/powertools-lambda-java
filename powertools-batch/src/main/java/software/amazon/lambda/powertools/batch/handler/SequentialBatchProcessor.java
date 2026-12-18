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

package software.amazon.lambda.powertools.batch.handler;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;

final class SequentialBatchProcessor {
    private SequentialBatchProcessor() {
    }

    static <T, F> List<F> process(List<T> records, Function<T, Optional<F>> processRecord,
                                  boolean failFast, Function<T, F> skippedRecordFailure) {
        List<F> failures = new ArrayList<>();
        boolean skipRemaining = false;
        for (T record : records) {
            if (skipRemaining) {
                failures.add(skippedRecordFailure.apply(record));
                continue;
            }
            Optional<F> failure = processRecord.apply(record);
            if (failure.isPresent()) {
                failures.add(failure.get());
                skipRemaining = failFast;
            }
        }
        return failures;
    }

    static void checkParallel(boolean failFast) {
        if (failFast) {
            throw new UnsupportedOperationException(
                    "Fail fast is not supported in parallel mode; use processBatch instead");
        }
    }
}
