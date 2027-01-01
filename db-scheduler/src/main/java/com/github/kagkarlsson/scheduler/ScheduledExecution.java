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
package com.github.kagkarlsson.scheduler;

import com.github.kagkarlsson.scheduler.exceptions.DataClassMismatchException;
import com.github.kagkarlsson.scheduler.exceptions.MissingRawDataException;
import com.github.kagkarlsson.scheduler.task.Execution;
import com.github.kagkarlsson.scheduler.task.TaskInstance;
import com.github.kagkarlsson.scheduler.task.TaskInstanceId;
import java.time.Instant;
import java.util.Objects;

public class ScheduledExecution<DATA_TYPE> {
  private final Class<DATA_TYPE> dataClass;
  private final TaskInstance<?> taskInstance;
  private final Instant executionTime;
  private final boolean picked;
  private final String pickedBy;
  private final int consecutiveFailures;
  private final Instant lastFailure;
  private final Instant lastSuccess;

  public ScheduledExecution(Class<DATA_TYPE> dataClass, Execution execution) {
    this.dataClass = dataClass;
    this.taskInstance = execution.taskInstance;
    this.executionTime = execution.getExecutionTime();
    this.picked = execution.picked;
    this.pickedBy = execution.pickedBy;
    this.consecutiveFailures = execution.consecutiveFailures;
    this.lastFailure = execution.lastFailure;
    this.lastSuccess = execution.lastSuccess;
  }

  public ScheduledExecution(
      Class<DATA_TYPE> dataClass,
      String taskName,
      String instanceId,
      DATA_TYPE data,
      Instant executionTime) {
    this.dataClass = dataClass;
    this.taskInstance = new TaskInstance<>(taskName, instanceId, data);
    this.executionTime = executionTime;
    this.picked = false;
    this.pickedBy = null;
    this.consecutiveFailures = 0;
    this.lastFailure = null;
    this.lastSuccess = null;
  }

  public TaskInstanceId getTaskInstance() {
    return taskInstance;
  }

  public Instant getExecutionTime() {
    return executionTime;
  }

  @SuppressWarnings("unchecked")
  public DATA_TYPE getData() {
    Object data = taskInstance.getData();
    if (data == null) {
      return null;
    } else if (dataClass.isInstance(data)) {
      return (DATA_TYPE) data;
    }
    throw new DataClassMismatchException(dataClass, data.getClass());
  }

  public boolean hasRawData() {
    Object data = taskInstance.getData();
    return data == null || data.getClass().equals(byte[].class);
  }

  public byte[] getRawData() {
    if (!hasRawData()) {
      throw new MissingRawDataException(dataClass);
    }

    return (byte[]) taskInstance.getData();
  }

  public Instant getLastSuccess() {
    return lastSuccess;
  }

  public Instant getLastFailure() {
    return lastFailure;
  }

  public int getConsecutiveFailures() {
    return consecutiveFailures;
  }

  public boolean isPicked() {
    return picked;
  }

  public String getPickedBy() {
    return pickedBy;
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ScheduledExecution<?> that = (ScheduledExecution<?>) o;
    return Objects.equals(executionTime, that.executionTime)
        && Objects.equals(taskInstance, that.taskInstance);
  }

  @Override
  public int hashCode() {
    return Objects.hash(executionTime, taskInstance);
  }

  @Override
  public String toString() {
    return "ScheduledExecution{"
        + "taskInstance="
        + taskInstance
        + ", executionTime="
        + executionTime
        + ", picked="
        + picked
        + ", pickedBy="
        + pickedBy
        + '}';
  }
}
