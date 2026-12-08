package org.checkita.dqf.storage

import org.checkita.dqf.config.Enums.DQStorageType
import org.checkita.dqf.storage.Connections.DqStorageJdbcConnection
import org.checkita.dqf.storage.Managers.DqStorageManager

import java.nio.file.Path

class JdbcDqStorageSpec extends ManagedDqStorageContract {

  protected def storageName: String = "JDBC DQ Storage (SQLite)"
  protected def storageType: DQStorageType = DQStorageType.SQLite

  // SQLite stores NaN as NULL while metric result must not be NULL: saving of NaN results fails.
  override protected def keepsNaN: Boolean = false

  override protected def storageUrl(dir: Path): String = dir.resolve("dq.db").toString

  override protected def prepare(storage: DqStorageManager): Unit = storage.getConnection match {
    case connection: DqStorageJdbcConnection => new MigrationRunner(connection).run()
    case other => fail(s"JDBC connection is expected but got ${other.getClass.getSimpleName}.")
  }

  storageName must {
    "report failure to save results of one kind and save the rest" in withStorage() { storage =>
      // SQLite is not able to keep NaN results: saving of regular metrics fails.
      val outcomes = storage.save(resultSet(
        Seq(regular("avg", 1, Double.NaN)),
        Seq(composed("ratio", 1, 0.5))
      ))

      outcomes.filter(_.status.isFailure).map(_.resultKind) shouldEqual Seq("regular metrics")
      storage.history(jobId, referenceDate).load("ratio", MetricKind.Composed, HistoryWindow.LastRecords(1)) shouldEqual
        Seq(record(1, 0.5, "COMPOSED"))
    }
  }
}
