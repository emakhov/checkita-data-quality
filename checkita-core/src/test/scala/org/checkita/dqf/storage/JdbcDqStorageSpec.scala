package org.checkita.dqf.storage

import org.checkita.dqf.config.Enums.DQStorageType
import com.zaxxer.hikari.HikariDataSource
import org.checkita.dqf.storage.Adapters.JdbcDqStorage

import java.nio.file.Path

class JdbcDqStorageSpec extends ManagedDqStorageContract {

  protected def storageName: String = "JDBC DQ Storage (SQLite)"
  protected def storageType: DQStorageType = DQStorageType.SQLite

  // SQLite stores NaN as NULL while metric result must not be NULL: saving of NaN results fails.
  override protected def keepsNaN: Boolean = false

  override protected def storageUrl(dir: Path): String = dir.resolve("dq.db").toString

  storageName must {
    "close connection pool when it is closed" in {
      var dataSource: Option[HikariDataSource] = None

      withStorage() {
        case storage: JdbcDqStorage =>
          dataSource = Some(storage.ds.getDataSource).collect { case ds: HikariDataSource => ds }
          storage.save(resultSet(Seq(regular("row_count", 1, 101))))
          dataSource.map(_.isClosed) shouldEqual Some(false)
        case other => fail(s"JDBC DQ Storage is expected but got ${other.getClass.getSimpleName}.")
      }

      dataSource.map(_.isClosed) shouldEqual Some(true)
    }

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
