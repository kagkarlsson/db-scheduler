package com.github.kagkarlsson.scheduler;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.github.kagkarlsson.scheduler.exceptions.DataClassMismatchException;
import com.github.kagkarlsson.scheduler.task.Execution;
import com.github.kagkarlsson.scheduler.task.TaskInstance;
import com.github.kagkarlsson.scheduler.task.helper.OneTimeTask;
import java.time.Instant;
import org.hamcrest.CoreMatchers;
import org.junit.jupiter.api.Test;

public class ScheduledExecutionTest {

  @Test
  public void test_equals() {
    Instant now = Instant.now();
    assertEquals(createExecution("task", "1", now), createExecution("task", "1", now));
    assertNotEquals(createExecution("task", "1", now), createExecution("task2", "1", now));
    assertNotEquals(createExecution("task", "1", now), createExecution("task", "2", now));
    assertNotEquals(
        createExecution("task", "1", now), createExecution("task", "1", now.plusSeconds(1)));
  }

  private ScheduledExecution<Void> createExecution(
      String taskname, String id, Instant executionTime) {
    OneTimeTask<Integer> task =
        TestTasks.oneTime(taskname, Integer.class, (instance, executionContext) -> {});
    return new ScheduledExecution<Void>(
        Void.class, new Execution(executionTime, task.instance(id)));
  }

  @Test
  public void test_data_class_type_equals() {
    Instant now = Instant.now();
    OneTimeTask<Integer> task =
        TestTasks.oneTime("OneTime", Integer.class, (instance, executionContext) -> {});
    Execution execution = new Execution(now, task.instance("id1", Integer.valueOf(1)));

    ScheduledExecution<Integer> scheduledExecution =
        new ScheduledExecution<>(Integer.class, execution);
    assertEquals(Integer.valueOf(1), scheduledExecution.getData());
  }

  @Test
  public void test_data_class_type_not_equals() {
    DataClassMismatchException dataClassMismatchException =
        assertThrows(
            DataClassMismatchException.class,
            () -> {
              Instant now = Instant.now();
              OneTimeTask<Integer> task =
                  TestTasks.oneTime("OneTime", Integer.class, (instance, executionContext) -> {});
              Execution execution =
                  new Execution(
                      now, task.instance("id1", Integer.valueOf(1))); // Data class is an integer

              new ScheduledExecution<>(String.class, execution)
                  .getData(); // Instantiate with incorrect type
            });

    assertThat(
        dataClassMismatchException.getMessage(), CoreMatchers.containsString("Task data mismatch"));
  }

  @Test
  public void test_constructor_taking_data_directly() {
    Instant now = Instant.now();

    ScheduledExecution<Integer> scheduledExecution =
        new ScheduledExecution<>(Integer.class, "task", "id1", 1, now);
    assertEquals(Integer.valueOf(1), scheduledExecution.getData());
    assertEquals("task", scheduledExecution.getTaskInstance().getTaskName());
    assertEquals("id1", scheduledExecution.getTaskInstance().getId());
    assertEquals(now, scheduledExecution.getExecutionTime());
    assertEquals(null, scheduledExecution.getLastSuccess());
    assertEquals(null, scheduledExecution.getLastFailure());
    assertEquals(0, scheduledExecution.getConsecutiveFailures());
    assertEquals(false, scheduledExecution.isPicked());
    assertEquals(null, scheduledExecution.getPickedBy());
  }

  @Test
  public void test_constructor_copies_values_from_execution() {
    Instant now = Instant.now();
    Execution execution =
        new Execution(
            now,
            new TaskInstance<>("task", "id1", 1),
            true,
            "worker-1",
            now.minusSeconds(60),
            now.minusSeconds(30),
            3,
            null,
            1L);

    ScheduledExecution<Integer> scheduledExecution =
        new ScheduledExecution<>(Integer.class, execution);
    assertEquals(now, scheduledExecution.getExecutionTime());
    assertEquals(true, scheduledExecution.isPicked());
    assertEquals("worker-1", scheduledExecution.getPickedBy());
    assertEquals(now.minusSeconds(60), scheduledExecution.getLastSuccess());
    assertEquals(now.minusSeconds(30), scheduledExecution.getLastFailure());
    assertEquals(3, scheduledExecution.getConsecutiveFailures());
  }
}
