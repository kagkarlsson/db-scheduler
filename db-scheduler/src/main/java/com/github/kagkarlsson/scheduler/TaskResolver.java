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

import static java.util.function.Function.identity;

import com.github.kagkarlsson.scheduler.event.SchedulerListener.SchedulerEventType;
import com.github.kagkarlsson.scheduler.event.SchedulerListeners;
import com.github.kagkarlsson.scheduler.task.Task;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@SuppressWarnings("rawtypes")
public class TaskResolver {

  private static final Logger LOG = LoggerFactory.getLogger(TaskResolver.class);
  private final SchedulerListeners schedulerListeners;
  private final Clock clock;
  private final Map<String, Task> taskMap;
  private final UUID schedulerInstanceId = UUID.randomUUID();
  private final Map<String, UnresolvedTask> unresolvedTasks = new ConcurrentHashMap<>();

  public TaskResolver(
      SchedulerListeners schedulerListeners, Clock clock, List<Task<?>> knownTasks) {
    this.schedulerListeners = schedulerListeners;
    this.clock = clock;
    this.taskMap = knownTasks.stream().collect(Collectors.toMap(Task::getName, identity()));
  }

  public Optional<Task> resolve(Resolvable resolvable) {
    return resolve(resolvable, true);
  }

  public Optional<Task> resolve(Resolvable resolvable, boolean addUnresolvedToExclusionFilter) {
    String taskName = resolvable.getTaskName();

    Task task = taskMap.get(taskName);
    if (task == null && addUnresolvedToExclusionFilter) {
      addUnresolved(taskName, resolvable.getExecutionTime());
      schedulerListeners.onSchedulerEvent(SchedulerEventType.UNRESOLVED_TASK);
      LOG.info(
          "Found execution with unknown task-name '{}'. Adding it to the list of known unresolved task-names.",
          taskName);
    }
    return Optional.ofNullable(task);
  }

  private void addUnresolved(String taskName, Instant executionTime) {
    unresolvedTasks.putIfAbsent(taskName, new UnresolvedTask(taskName, executionTime));
  }

  public void addTask(Task task) {
    taskMap.put(task.getName(), task);
  }

  public UUID getSchedulerInstanceId() {
    return schedulerInstanceId;
  }

  public List<String> getKnownTaskNames() {
    return taskMap.keySet().stream().sorted().toList();
  }

  public List<UnresolvedTask> getUnresolved() {
    return new ArrayList<>(unresolvedTasks.values());
  }

  public List<String> getUnresolvedTaskNames(Duration unresolvedFor) {
    return unresolvedTasks.values().stream()
        .filter(
            unresolved ->
                Duration.between(unresolved.firstUnresolved, clock.now()).toMillis()
                    > unresolvedFor.toMillis())
        .map(UnresolvedTask::getTaskName)
        .collect(Collectors.toList());
  }

  public boolean isUnresolved(String taskName) {
    return unresolvedTasks.containsKey(taskName);
  }

  public void clearUnresolved(String taskName) {
    unresolvedTasks.remove(taskName);
  }

  public class UnresolvedTask {

    private final String taskName;
    private final Instant firstUnresolved;

    public UnresolvedTask(String taskName, Instant executionTime) {
      this.taskName = taskName;
      firstUnresolved = executionTime;
    }

    public String getTaskName() {
      return taskName;
    }
  }
}
