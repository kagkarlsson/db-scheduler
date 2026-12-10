package com.github.kagkarlsson.scheduler.functional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.github.kagkarlsson.scheduler.DbUtils;
import com.github.kagkarlsson.scheduler.EmbeddedPostgresqlExtension;
import com.github.kagkarlsson.scheduler.Scheduler;
import com.github.kagkarlsson.scheduler.SchedulerName;
import com.github.kagkarlsson.scheduler.TestTasks;
import com.github.kagkarlsson.scheduler.event.SchedulerListener.SchedulerEventType;
import com.github.kagkarlsson.scheduler.helper.TestableListener;
import com.github.kagkarlsson.scheduler.jdbc.JdbcTaskRepository;
import com.github.kagkarlsson.scheduler.task.helper.OneTimeTask;
import com.github.kagkarlsson.scheduler.task.helper.Tasks;
import com.github.kagkarlsson.scheduler.testhelper.ManualScheduler;
import com.github.kagkarlsson.scheduler.testhelper.SettableClock;
import com.github.kagkarlsson.scheduler.testhelper.TestHelper;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Collections;
import java.util.regex.Pattern;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.slf4j.LoggerFactory;

public class DeleteUnresolvedTest {

  public static final ZoneId ZONE = ZoneId.systemDefault();
  private static final LocalDate DATE = LocalDate.of(2018, 3, 1);
  private static final LocalTime TIME = LocalTime.of(8, 0);
  private SettableClock clock;

  @RegisterExtension
  public EmbeddedPostgresqlExtension postgres = new EmbeddedPostgresqlExtension();

  @BeforeEach
  public void setUp() {
    clock = new SettableClock();
    clock.set(ZonedDateTime.of(DATE, TIME, ZONE).toInstant());
  }

  @Test
  public void should_delete_executions_with_old_unresolved_tasknames() {

    OneTimeTask<Void> onetime = Tasks.oneTime("onetime").execute(TestTasks.DO_NOTHING);

    TestableListener testableListener = new TestableListener(false, Collections.emptyList());
    // Missing task with name 'onetime'
    ManualScheduler scheduler =
        TestHelper.createManualScheduler(postgres.getDataSource())
            .clock(clock)
            .addSchedulerListener(testableListener)
            .build();

    scheduler.schedule(onetime.instance("id1"), clock.now());
    assertEquals(0, testableListener.getCount(SchedulerEventType.UNRESOLVED_TASK));

    scheduler.runAnyDueExecutions();
    assertEquals(1, testableListener.getCount(SchedulerEventType.UNRESOLVED_TASK));

    assertEquals(1, DbUtils.countExecutions(postgres.getDataSource()));

    scheduler.runDeadExecutionDetection();
    assertEquals(1, DbUtils.countExecutions(postgres.getDataSource()));

    clock.set(clock.now().plus(Duration.ofDays(30)));
    scheduler.runDeadExecutionDetection();
    assertEquals(0, DbUtils.countExecutions(postgres.getDataSource()));

    scheduler.runDeadExecutionDetection();
  }

  @Test
  void shouldLogKnownTasksAndSchedulerIdentityWhenDeletingUnresolvedExecutions() {
    var missing = Tasks.oneTime("missing").execute(TestTasks.DO_NOTHING);
    var alpha = Tasks.oneTime("alpha").execute(TestTasks.DO_NOTHING);
    var zeta = Tasks.oneTime("zeta").execute(TestTasks.DO_NOTHING);
    var builder =
        TestHelper.createManualScheduler(postgres.getDataSource(), zeta, alpha).clock(clock);
    builder.schedulerName(new SchedulerName.Fixed("manual"));
    var scheduler = builder.build();

    var logger = (Logger) LoggerFactory.getLogger(Scheduler.class);
    var repositoryLogger = (Logger) LoggerFactory.getLogger(JdbcTaskRepository.class);
    var appender = new ListAppender<ILoggingEvent>();
    appender.start();
    logger.addAppender(appender);
    repositoryLogger.addAppender(appender);
    try {
      scheduler.schedule(missing.instance("id1"), clock.now());
      scheduler.runAnyDueExecutions();

      var initialWarnings =
          appender.list.stream()
              .filter(event -> event.getLevel() == Level.WARN)
              .filter(
                  event ->
                      event.getFormattedMessage().startsWith("Failed to find implementation"))
              .toList();
      assertThat(initialWarnings).hasSize(1);
      var initialMessage = initialWarnings.get(0).getFormattedMessage();
      assertThat(initialMessage)
          .contains("known tasks: [alpha, zeta]", "task with name 'missing'", "Scheduler name: manual");
      var instanceId =
          Pattern.compile("instance-id: ([0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}),")
              .matcher(initialMessage);
      assertThat(instanceId.find()).isTrue();
      assertThat(DbUtils.countExecutions(postgres.getDataSource())).isEqualTo(1);

      clock.set(clock.now().plus(Duration.ofDays(30)));
      scheduler.runDeadExecutionDetection();

      var warnings =
          appender.list.stream()
              .filter(event -> event.getLevel() == Level.WARN)
              .filter(event -> event.getFormattedMessage().startsWith("Deleting all executions"))
              .toList();
      assertThat(warnings).hasSize(1);
      var message = warnings.get(0).getFormattedMessage();
      assertThat(message)
          .contains(
              "task with name 'missing'",
              "Scheduler name: manual",
              "known tasks: [alpha, zeta]",
              "instance-id: " + instanceId.group(1));
      assertThat(DbUtils.countExecutions(postgres.getDataSource())).isZero();
    } finally {
      repositoryLogger.detachAppender(appender);
      logger.detachAppender(appender);
      appender.stop();
    }
  }
}
