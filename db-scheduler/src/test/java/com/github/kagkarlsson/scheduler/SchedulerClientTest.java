package com.github.kagkarlsson.scheduler;

import static com.github.kagkarlsson.scheduler.SchedulerClient.Builder.create;
import static com.github.kagkarlsson.scheduler.SchedulerClient.ScheduleOptions.WHEN_EXISTS_DO_NOTHING;
import static com.github.kagkarlsson.scheduler.SchedulerClient.ScheduleOptions.WHEN_EXISTS_RESCHEDULE;
import static com.github.kagkarlsson.scheduler.SchedulerClient.ScheduleOptions.defaultOptions;
import static java.time.Duration.ofSeconds;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import co.unruly.matchers.OptionalMatchers;
import com.github.kagkarlsson.scheduler.TestTasks.SavingHandler;
import com.github.kagkarlsson.scheduler.event.SchedulerListeners;
import com.github.kagkarlsson.scheduler.jdbc.JdbcTaskRepository;
import com.github.kagkarlsson.scheduler.serializer.JavaSerializer;
import com.github.kagkarlsson.scheduler.task.ExecutionContext;
import com.github.kagkarlsson.scheduler.task.SchedulableInstance;
import com.github.kagkarlsson.scheduler.task.ScheduledTaskInstance;
import com.github.kagkarlsson.scheduler.task.TaskInstance;
import com.github.kagkarlsson.scheduler.task.TaskInstanceId;
import com.github.kagkarlsson.scheduler.task.VoidExecutionHandler;
import com.github.kagkarlsson.scheduler.task.helper.OneTimeTask;
import com.github.kagkarlsson.scheduler.task.helper.RecurringTask;
import com.github.kagkarlsson.scheduler.task.schedule.FixedDelay;
import com.github.kagkarlsson.scheduler.testhelper.ManualScheduler;
import com.github.kagkarlsson.scheduler.testhelper.SettableClock;
import com.github.kagkarlsson.scheduler.testhelper.TestHelper;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.hamcrest.CoreMatchers;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

public class SchedulerClientTest {

  @RegisterExtension public EmbeddedPostgresqlExtension DB = new EmbeddedPostgresqlExtension();

  private ManualScheduler scheduler;
  private SettableClock settableClock;

  private TestTasks.CountingHandler<Void> onetimeTaskHandlerA;
  private OneTimeTask<Void> oneTimeTaskA;

  private TestTasks.CountingHandler<Void> onetimeTaskHandlerB;
  private OneTimeTask<Void> oneTimeTaskB;

  private ScheduleAnotherTaskHandler<Void> scheduleAnother;
  private OneTimeTask<Void> scheduleAnotherTask;

  private SavingHandler<String> savingHandler;
  private OneTimeTask<String> savingTask;
  private OneTimeTask<Integer> oneTimeTaskC;
  private VoidExecutionHandler<Integer> onetimeTaskHandlerC;

  @BeforeEach
  public void setUp() {
    settableClock = new SettableClock();

    onetimeTaskHandlerA = new TestTasks.CountingHandler<>();
    oneTimeTaskA = TestTasks.oneTime("OneTimeA", Void.class, onetimeTaskHandlerA);

    oneTimeTaskB = TestTasks.oneTime("OneTimeB", Void.class, onetimeTaskHandlerB);
    onetimeTaskHandlerB = new TestTasks.CountingHandler<>();

    oneTimeTaskC = TestTasks.oneTime("OneTimeC", Integer.class, onetimeTaskHandlerC);
    onetimeTaskHandlerC = new TestTasks.CountingHandler<>();

    scheduleAnother =
        new ScheduleAnotherTaskHandler<>(
            oneTimeTaskA.instance("secondTask"), settableClock.now().plusSeconds(1));
    scheduleAnotherTask = TestTasks.oneTime("ScheduleAnotherTask", Void.class, scheduleAnother);

    savingHandler = new SavingHandler<>();
    savingTask = TestTasks.oneTime("SavingTask", String.class, savingHandler);

    scheduler =
        TestHelper.createManualScheduler(
                DB.getDataSource(), oneTimeTaskA, oneTimeTaskB, scheduleAnotherTask, savingTask)
            .clock(settableClock)
            .start();
  }

  @Test
  public void client_should_be_able_to_schedule_executions() {
    SchedulerClient client = create(DB.getDataSource()).build();

    // test deprecated method
    client.schedule(oneTimeTaskA.instance("1"), settableClock.now());
    assertFalse(client.scheduleIfNotExists(oneTimeTaskA.instance("1"), settableClock.now()));

    scheduler.runAnyDueExecutions();
    assertThat(onetimeTaskHandlerA.timesExecuted.get(), CoreMatchers.is(1));

    // test new method
    client.scheduleIfNotExists(oneTimeTaskA.instance("1"), settableClock.now());
    assertFalse(client.scheduleIfNotExists(oneTimeTaskA.instance("1"), settableClock.now()));

    scheduler.runAnyDueExecutions();
    assertThat(onetimeTaskHandlerA.timesExecuted.get(), CoreMatchers.is(2));
  }

  @Test
  public void client_should_be_able_to_schedule_batch_executions() {
    SchedulerClient client = create(DB.getDataSource()).build();

    client.scheduleBatch(
        Stream.of(oneTimeTaskA.instance("1"), oneTimeTaskA.instance("2")), settableClock.now());
    scheduler.runAnyDueExecutions();

    assertThat(onetimeTaskHandlerA.timesExecuted.get(), CoreMatchers.is(2));
  }

  @Test
  public void client_should_schedule_batch_if_not_exists_from_streams() {
    SchedulerClient client = create(DB.getDataSource(), oneTimeTaskA).build();
    Instant firstExecutionTime = settableClock.now();
    TaskInstance<Void> first = oneTimeTaskA.instance("batch-first");
    TaskInstance<Void> duplicate = oneTimeTaskA.instance("batch-first");

    client.scheduleBatchIfNotExists(Stream.of(first, duplicate), firstExecutionTime);
    client.scheduleBatchIfNotExists(
        Stream.of(
            SchedulableInstance.of(
                oneTimeTaskA.instance("batch-second"), firstExecutionTime.plusSeconds(1)),
            SchedulableInstance.of(
                oneTimeTaskA.instance("batch-first"), firstExecutionTime.plusSeconds(2))));

    assertThat(client.getScheduledExecutions(), hasSize(2));
    assertEquals(
        firstExecutionTime,
        client
            .getScheduledExecution(TaskInstanceId.of(oneTimeTaskA.getName(), "batch-first"))
            .orElseThrow()
            .getExecutionTime());
  }

  @Test
  public void scheduler_should_forward_batch_if_not_exists_overloads() {
    Instant executionTime = settableClock.now();
    TaskInstance<Void> first = oneTimeTaskA.instance("scheduler-batch-first");
    TaskInstance<Void> second = oneTimeTaskA.instance("scheduler-batch-second");

    scheduler.scheduleBatchIfNotExists(List.of(first, second), executionTime);
    scheduler.scheduleBatchIfNotExists(
        List.of(
            SchedulableInstance.of(oneTimeTaskA.instance("scheduler-batch-third"), executionTime)));

    assertEquals(3, scheduler.getScheduledExecutions().size());
  }

  @Test
  public void should_be_able_to_schedule_other_executions_from_an_executionhandler() {
    scheduler.schedule(scheduleAnotherTask.instance("1"), settableClock.now());
    scheduler.runAnyDueExecutions();
    assertThat(scheduleAnother.timesExecuted, CoreMatchers.is(1));
    assertThat(onetimeTaskHandlerA.timesExecuted.get(), CoreMatchers.is(0));

    scheduler.tick(ofSeconds(1));
    scheduler.runAnyDueExecutions();
    assertThat(onetimeTaskHandlerA.timesExecuted.get(), CoreMatchers.is(1));
  }

  @Test
  public void client_should_be_able_to_fetch_executions_for_task() {
    SchedulerClient client = create(DB.getDataSource(), oneTimeTaskA, oneTimeTaskB).build();
    client.schedule(oneTimeTaskA.instance("1"), settableClock.now());
    client.schedule(oneTimeTaskA.instance("2"), settableClock.now());
    client.schedule(oneTimeTaskB.instance("10"), settableClock.now());
    client.schedule(oneTimeTaskB.instance("11"), settableClock.now());
    client.schedule(oneTimeTaskB.instance("12"), settableClock.now());

    assertThat(countAllExecutions(client), is(5));
    assertThat(client.getScheduledExecutions().size(), is(5));
    assertThat(countExecutionsForTask(client, oneTimeTaskA.getName(), Void.class), is(2));
    assertThat(countExecutionsForTask(client, oneTimeTaskB.getName(), Void.class), is(3));
    assertThat(
        client.getScheduledExecutionsForTask(oneTimeTaskB.getName(), Void.class).size(), is(3));
  }

  @Test
  public void client_should_use_configured_clock_when_scheduling() {
    RecurringTask<Void> recurringTask =
        TestTasks.recurring("Recurring", FixedDelay.ofHours(1), TestTasks.DO_NOTHING);
    Instant fixedNow = Instant.parse("2020-01-01T00:00:00Z");
    settableClock.set(fixedNow);

    SchedulerClient client = create(DB.getDataSource(), recurringTask).clock(settableClock).build();
    client.scheduleIfNotExists(recurringTask.schedulableInstance(RecurringTask.INSTANCE));

    assertThat(
        client
            .getScheduledExecution(TaskInstanceId.of("Recurring", RecurringTask.INSTANCE))
            .get()
            .getExecutionTime(),
        is(fixedNow));
  }

  @Test
  public void client_should_be_able_to_fetch_single_scheduled_execution() {
    SchedulerClient client = create(DB.getDataSource(), oneTimeTaskA).build();
    client.schedule(oneTimeTaskA.instance("1"), settableClock.now());

    assertThat(
        client.getScheduledExecution(TaskInstanceId.of(oneTimeTaskA.getName(), "1")),
        not(OptionalMatchers.empty()));
    assertThat(
        client.getScheduledExecution(TaskInstanceId.of(oneTimeTaskA.getName(), "2")),
        OptionalMatchers.empty());
    assertThat(
        client.getScheduledExecution(TaskInstanceId.of(oneTimeTaskB.getName(), "1")),
        OptionalMatchers.empty());
  }

  @Test
  public void client_should_be_able_to_reschedule_executions() {
    String data1 = "data1";
    String data2 = "data2";

    scheduler.schedule(savingTask.instance("1", data1), settableClock.now().plusSeconds(1));
    scheduler.reschedule(savingTask.instance("1"), settableClock.now());
    scheduler.runAnyDueExecutions();
    assertThat(savingHandler.savedData, CoreMatchers.is(data1));

    scheduler.schedule(savingTask.instance("2", "none"), settableClock.now().plusSeconds(1));
    scheduler.reschedule(savingTask.instance("2"), settableClock.now(), data2);
    scheduler.runAnyDueExecutions();
    assertThat(savingHandler.savedData, CoreMatchers.is(data2));

    scheduler.tick(ofSeconds(1));
    scheduler.runAnyDueExecutions();
    assertThat(savingHandler.savedData, CoreMatchers.is(data2));
  }

  @Test
  public void client_should_be_able_to_try_reschedule_executions() {
    String data = "try-reschedule-data";
    TaskInstanceId taskInstanceId = TaskInstanceId.of(savingTask.getName(), "try-reschedule");
    scheduler.schedule(
        savingTask.instance(taskInstanceId.getId(), data), settableClock.now().plusSeconds(10));

    assertTrue(scheduler.tryReschedule(taskInstanceId, settableClock.now()));
    assertFalse(
        scheduler.tryReschedule(
            TaskInstanceId.of("missing-task", "missing-id"), settableClock.now()));

    scheduler.runAnyDueExecutions();
    assertThat(savingHandler.savedData, CoreMatchers.is(data));
  }

  @Test
  public void try_reschedule_should_update_data_and_preserve_it_for_null() {
    var instance = savingTask.instance("try-reschedule-data", "original");
    scheduler.schedule(instance, settableClock.now().plusSeconds(10));

    assertTrue(scheduler.tryReschedule(instance, settableClock.now(), "updated"));
    assertTrue(scheduler.tryReschedule(instance, settableClock.now(), null));
    assertFalse(
        scheduler.tryReschedule(
            TaskInstanceId.of("missing", "missing"), settableClock.now(), "data"));

    scheduler.runAnyDueExecutions();
    assertThat(savingHandler.savedData, CoreMatchers.is("updated"));
  }

  @Test
  public void reschedule_variants_should_notify_once_only_on_success() {
    var repository = mock(TaskRepository.class);
    var listeners = mock(SchedulerListeners.class);
    var client = new SchedulerClient.StandardSchedulerClient(repository, listeners, settableClock);
    var instance = savingTask.instance("listener", "original");
    var executionTime = settableClock.now();
    when(repository.rescheduleIfNotPicked(any(), any())).thenReturn(true);

    assertTrue(client.reschedule(instance, executionTime, "updated"));
    verify(listeners).onExecutionScheduled(instance, executionTime);
    assertTrue(client.tryReschedule(instance, executionTime, "updated"));
    verify(listeners, times(2)).onExecutionScheduled(instance, executionTime);
    assertTrue(client.tryReschedule(instance, executionTime));
    verify(listeners, times(3)).onExecutionScheduled(instance, executionTime);

    when(repository.rescheduleIfNotPicked(any(), any())).thenReturn(false);
    assertFalse(client.tryReschedule(instance, executionTime, "ignored"));
    verifyNoMoreInteractions(listeners);
  }

  @Test
  public void concurrent_clients_should_reschedule_without_version_conflict() throws Exception {
    TaskInstance<Void> instance = oneTimeTaskA.instance("1");
    var repository =
        spy(
            new JdbcTaskRepository(
                DB.getDataSource(),
                false,
                JdbcTaskRepository.DEFAULT_TABLE_NAME,
                new TaskResolver(SchedulerListeners.NOOP, settableClock, List.of(oneTimeTaskA)),
                new SchedulerName.Fixed("client"),
                false,
                settableClock));
    repository.createIfNotExists(
        new ScheduledTaskInstance(instance, settableClock.now().plusSeconds(1)));

    var bothClientsAreAboutToReschedule = new CyclicBarrier(2);
    doAnswer(
            invocation -> {
              bothClientsAreAboutToReschedule.await(5, TimeUnit.SECONDS);
              return invocation.callRealMethod();
            })
        .when(repository)
        .rescheduleIfNotPicked(any(), any());

    SchedulerClient firstClient =
        new SchedulerClient.StandardSchedulerClient(repository, settableClock);
    SchedulerClient secondClient =
        new SchedulerClient.StandardSchedulerClient(repository, settableClock);
    var executor = Executors.newFixedThreadPool(2);
    try {
      var firstReschedule =
          executor.submit(
              () -> firstClient.reschedule(instance, settableClock.now().plusSeconds(2)));
      var secondReschedule =
          executor.submit(
              () -> secondClient.reschedule(instance, settableClock.now().plusSeconds(2)));

      assertDoesNotThrow(
          () -> {
            assertTrue(firstReschedule.get(5, TimeUnit.SECONDS));
            assertTrue(secondReschedule.get(5, TimeUnit.SECONDS));
          });
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  public void client_should_be_able_to_reschedule_executions_via_schedule_when_exists_reschedule() {
    String data1 = "data1";
    String data2 = "data2";
    String data3 = "data3";

    scheduler.schedule(
        savingTask.instance("1", data1), settableClock.now(), WHEN_EXISTS_RESCHEDULE);
    scheduler.runAnyDueExecutions();
    assertThat(savingHandler.savedData, CoreMatchers.is(data1));

    scheduler.schedule(
        savingTask.instance("2", data3),
        settableClock.now().plusSeconds(1),
        WHEN_EXISTS_RESCHEDULE);
    scheduler.schedule(
        savingTask.instance("2", data2), settableClock.now(), WHEN_EXISTS_RESCHEDULE);
    scheduler.runAnyDueExecutions();
    assertThat(savingHandler.savedData, CoreMatchers.is(data2));

    scheduler.tick(ofSeconds(1));
    scheduler.runAnyDueExecutions();
    assertThat(savingHandler.savedData, CoreMatchers.is(data2));
  }

  @Test
  public void
      client_should_do_nothing_when_task_instance_exists_and_schedule_with_when_exists_do_nothing() {
    String data1 = "data1";
    String data2 = "data2";
    String data3 = "data3";

    Instant now = settableClock.now();
    scheduler.schedule(
        savingTask.instance("1", data1), now, defaultOptions().whenExistsReschedule());
    scheduler.runAnyDueExecutions();
    assertThat(savingHandler.savedData, CoreMatchers.is(data1));

    scheduler.schedule(savingTask.instance("2", data3), now.plusSeconds(1), WHEN_EXISTS_DO_NOTHING);
    // try to overwrite with new data
    scheduler.schedule(savingTask.instance("2", data2), now, WHEN_EXISTS_DO_NOTHING);
    scheduler.runAnyDueExecutions();
    assertThat(savingHandler.savedData, CoreMatchers.is(data1));

    scheduler.tick(ofSeconds(1));
    scheduler.runAnyDueExecutions();
    assertThat(savingHandler.savedData, CoreMatchers.is(data3));
  }

  @SuppressWarnings("OptionalGetWithoutIsPresent")
  @Test
  public void raw_client_should_be_able_to_fetch_executions() {
    TaskInstance<Integer> instance = oneTimeTaskC.instance("1", 5);

    SchedulerClient clientWithTypes = create(DB.getDataSource(), oneTimeTaskC).build();
    clientWithTypes.schedule(instance, settableClock.now());

    SchedulerClient clientWithoutTypes = create(DB.getDataSource()).build();

    Optional<ScheduledExecution<Object>> e1 = clientWithoutTypes.getScheduledExecution(instance);
    assertThat(e1, not(OptionalMatchers.empty()));
    assertRawData(e1.get(), 5);

    List<ScheduledExecution<Object>> allScheduled = clientWithoutTypes.getScheduledExecutions();
    assertThat(allScheduled, hasSize(1));
    assertRawData(allScheduled.get(0), 5);

    List<ScheduledExecution<Object>> scheduledForTask =
        clientWithoutTypes.getScheduledExecutionsForTask(instance.getTaskName());
    assertThat(scheduledForTask, hasSize(1));
    assertRawData(scheduledForTask.get(0), 5);
  }

  private void assertRawData(ScheduledExecution<Object> se, Integer expectedValue) {
    assertTrue(se.hasRawData());
    assertEquals(expectedValue, new JavaSerializer().deserialize(Integer.class, se.getRawData()));
  }

  private int countAllExecutions(SchedulerClient client) {
    AtomicInteger counter = new AtomicInteger(0);
    client.fetchScheduledExecutions(
        (ScheduledExecution<Object> execution) -> {
          counter.incrementAndGet();
        });
    return counter.get();
  }

  private <T> int countExecutionsForTask(
      SchedulerClient client, String taskName, Class<T> dataClass) {
    AtomicInteger counter = new AtomicInteger(0);
    client.fetchScheduledExecutionsForTask(
        taskName,
        dataClass,
        (ScheduledExecution<T> execution) -> {
          counter.incrementAndGet();
        });
    return counter.get();
  }

  public static class ScheduleAnotherTaskHandler<T> implements VoidExecutionHandler<T> {
    private final TaskInstance<Void> secondTask;
    private final Instant instant;
    public int timesExecuted = 0;

    public ScheduleAnotherTaskHandler(TaskInstance<Void> secondTask, Instant instant) {
      this.secondTask = secondTask;
      this.instant = instant;
    }

    @Override
    public void execute(TaskInstance<T> taskInstance, ExecutionContext executionContext) {
      executionContext.getSchedulerClient().schedule(secondTask, instant);
      this.timesExecuted++;
    }
  }
}
