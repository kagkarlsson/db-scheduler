package com.github.kagkarlsson.scheduler.task.schedule;

import static org.assertj.core.api.Assertions.assertThat;

import com.github.kagkarlsson.scheduler.task.ExecutionComplete;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalTime;
import java.time.ZoneId;
import org.junit.jupiter.api.Test;

class ScheduleDescribeTest {

  private static final ZoneId OTHER_ZONE = ZoneId.of("Europe/Oslo");

  @Test
  void fixed_delay() {
    assertThat(FixedDelay.ofSeconds(10).describe()).isEqualTo("every 10s");
    assertThat(FixedDelay.ofMinutes(5).describe()).isEqualTo("every 5m");
    assertThat(FixedDelay.ofHours(1).describe()).isEqualTo("every 1h");
    assertThat(FixedDelay.ofMinutes(90).describe()).isEqualTo("every 1h30m");
    assertThat(FixedDelay.ofHours(48).describe()).isEqualTo("every 2d");
    assertThat(FixedDelay.of(Duration.ofSeconds(90061)).describe()).isEqualTo("every 1d1h1m1s");
    assertThat(FixedDelay.ofMillis(1500).describe()).isEqualTo("every 1s500ms");
    assertThat(FixedDelay.ofMillis(250).describe()).isEqualTo("every 250ms");
    assertThat(FixedDelay.of(Duration.ofNanos(1_000_500)).describe()).isEqualTo("every 1ms500ns");
    assertThat(FixedDelay.of(Duration.ZERO).describe()).isEqualTo("every 0s");
    assertThat(FixedDelay.of(Duration.ofMinutes(-5)).describe()).isEqualTo("every PT-5M");
  }

  @Test
  void cron() {
    assertThat(new CronSchedule("0 */15 * * * *").describe()).isEqualTo("cron 0 */15 * * * *");
    assertThat(new CronSchedule("0 0 8 * * *", OTHER_ZONE).describe())
        .isEqualTo("cron 0 0 8 * * *");
    assertThat(new CronSchedule("0 8 * * *", ZoneId.systemDefault(), CronStyle.UNIX).describe())
        .isEqualTo("cron 0 8 * * *");
    assertThat(new CronSchedule("-").describe()).isEqualTo("disabled");
    assertThat(new CronSchedule("-", OTHER_ZONE).describe()).isEqualTo("disabled");
  }

  @Test
  void persistent_cron_describes_its_cron_schedule() {
    assertThat(new PersistentCronSchedule("0 0 8 * * *", OTHER_ZONE).getSchedule().describe())
        .isEqualTo("cron 0 0 8 * * *");
  }

  @Test
  void daily() {
    assertThat(new Daily(LocalTime.of(8, 0)).describe()).isEqualTo("daily 08:00");
    assertThat(new Daily(LocalTime.of(16, 0), LocalTime.of(8, 0)).describe())
        .isEqualTo("daily 08:00, 16:00");
    assertThat(new Daily(LocalTime.of(8, 0, 30)).describe()).isEqualTo("daily 08:00:30");
    assertThat(new Daily(OTHER_ZONE, LocalTime.of(8, 0), LocalTime.of(16, 0)).describe())
        .isEqualTo("daily 08:00, 16:00");
  }

  @Test
  void disabled() {
    assertThat(new DisabledSchedule().describe()).isEqualTo("disabled");
    assertThat(Schedules.parseSchedule("-").describe()).isEqualTo("disabled");
  }

  @Test
  void custom_schedule_defaults_to_to_string() {
    Schedule custom =
        new Schedule() {
          @Override
          public Instant getNextExecutionTime(ExecutionComplete executionComplete) {
            return Schedule.NEVER;
          }

          @Override
          public boolean isDeterministic() {
            return true;
          }

          @Override
          public String toString() {
            return "my custom schedule";
          }
        };
    assertThat(custom.describe()).isEqualTo("my custom schedule");
  }

  @Test
  void to_string_is_unchanged() {
    assertThat(FixedDelay.ofMinutes(5).toString()).isEqualTo("FixedDelay duration=PT5M");
    assertThat(new Daily(ZoneId.of("UTC"), LocalTime.of(8, 0)).toString())
        .isEqualTo("Daily times=[08:00], zone=UTC");
    assertThat(new CronSchedule("0 0 8 * * *", ZoneId.of("UTC")).toString())
        .isEqualTo("CronSchedule pattern=0 0 8 * * *, cronStyle=SPRING53, zone=UTC");
  }
}
