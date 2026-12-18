package com.github.kagkarlsson.scheduler.compatibility;

import static org.assertj.core.api.Assertions.assertThat;

import com.github.kagkarlsson.scheduler.EmbeddedPostgresqlExtension;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

public class PostgresqlCompatibilityTest extends CompatibilityTest {

  @RegisterExtension
  public EmbeddedPostgresqlExtension postgres = new EmbeddedPostgresqlExtension();

  //    Enable if test gets flaky!
  //    @RegisterExtension
  //    public ChangeLogLevelsExtension changeLogLevels = new ChangeLogLevelsExtension(
  //        new
  // ChangeLogLevelsExtension.LogLevelOverride("com.github.kagkarlsson.scheduler.DueExecutionsBatch", Level.TRACE),
  //        new ChangeLogLevelsExtension.LogLevelOverride("com.github.kagkarlsson.scheduler.Waiter",
  // Level.DEBUG),
  //        new
  // ChangeLogLevelsExtension.LogLevelOverride("com.github.kagkarlsson.scheduler.Scheduler",
  // Level.DEBUG)
  //    );

  public PostgresqlCompatibilityTest() {
    super(true, true);
  }

  @Override
  public DataSource getDataSource() {
    return postgres.getDataSource();
  }

  @Override
  public boolean commitWhenAutocommitDisabled() {
    return false;
  }

  @Override
  protected String readDbSessionZone() {
    return querySingleString("SHOW timezone");
  }

  @Test
  public void primary_key_columns_should_not_be_lob_typed() {
    // Logical-replication tooling (e.g. AWS DMS) rejects tables with LOB (text) primary-key columns
    String taskNameType =
        querySingleString(
            "select data_type from information_schema.columns"
                + " where table_name = 'scheduled_tasks' and column_name = 'task_name'");
    String taskInstanceType =
        querySingleString(
            "select data_type from information_schema.columns"
                + " where table_name = 'scheduled_tasks' and column_name = 'task_instance'");
    assertThat(taskNameType).isEqualTo("character varying");
    assertThat(taskInstanceType).isEqualTo("character varying");
  }
}
