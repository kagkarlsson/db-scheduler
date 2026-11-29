/*
 * Copyright (C) Gustav Karlsson
 *
 * <p>Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file
 * except in compliance with the License. You may obtain a copy of the License at
 *
 * <p>http://www.apache.org/licenses/LICENSE-2.0
 *
 * <p>Unless required by applicable law or agreed to in writing, software distributed under the
 * License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either
 * express or implied. See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.github.kagkarlsson.scheduler.task.schedule;

import com.github.kagkarlsson.scheduler.task.ExecutionComplete;
import java.time.Instant;

public interface Schedule {

  Instant NEVER = Instant.parse("2500-01-01T12:00:00.00Z");

  Instant getNextExecutionTime(ExecutionComplete executionComplete);

  /** Used to get the first execution-time for a schedule. Simulates an ExecutionComplete event. */
  default Instant getInitialExecutionTime(Instant now) {
    return getNextExecutionTime(ExecutionComplete.simulatedSuccess(now));
  }

  boolean isDeterministic();

  default boolean isDisabled() {
    return false;
  }

  /**
   * A short, human-readable description of the schedule, for display, e.g. {@code "every 5m"},
   * {@code "daily 08:00, 16:00"} or {@code "cron 0 0 8 * * MON-FRI"}. Built-in schedules leave out
   * the zone and the cron style. Unlike {@link #toString()}, the format of the built-in schedules
   * is kept stable. Defaults to {@link #toString()} for custom schedules.
   */
  default String describe() {
    return toString();
  }
}
