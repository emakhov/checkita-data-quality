package org.checkita.dqf.context

import eu.timepit.refined.api.Refined
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import org.checkita.dqf.Common.{fs, settings, spark}
import org.checkita.dqf.appsettings.AppSettings
import org.checkita.dqf.config.Enums.TrendCheckRule
import org.checkita.dqf.config.RefinedTypes.ID
import org.checkita.dqf.config.jobconf.Checks.AverageBoundFullCheckConfig
import org.checkita.dqf.config.jobconf.JobConfig
import org.checkita.dqf.config.jobconf.Metrics.RowCountMetricConfig
import org.checkita.dqf.core.Source
import org.checkita.dqf.storage.HistoryWindow.LastRecords
import org.checkita.dqf.storage.Models.{ResultMetricError, ResultSet}
import org.checkita.dqf.storage._

import scala.concurrent.duration._
import scala.util.Failure

class DQBatchJobSpec extends AnyWordSpec with Matchers {

  private val jobId: String = "batch_job_with_storage"
  private val referenceDate = settings.referenceDateTime

  private val jobConfig = JobConfig(
    ID(jobId), None, None, Seq.empty, None, None, Seq.empty, Seq.empty, None, None, None, None
  )

  // source of three rows: row count metric always yields 3
  private val source = Source("numbers", spark.range(3).toDF("id"))
  private val rowCount = RowCountMetricConfig(ID("row_count"), None, Refined.unsafeApply("numbers"))
  private val rowCountTrend = AverageBoundFullCheckConfig(
    ID("row_count_trend"), None, Refined.unsafeApply("row_count"),
    TrendCheckRule.Record, Refined.unsafeApply("3"), None, Refined.unsafeApply(0.1)
  )

  private def job(storage: DqStorage, jobSettings: AppSettings = settings): DQBatchJob = DQBatchJob(
    jobConfig, Seq(source), Seq(rowCount), checks = Seq(rowCountTrend), storage = storage
  )(jobId, jobSettings, spark, fs)

  /** Builds storage that holds row counts for previous days: the latest day goes first. */
  private def storageWith(previousRowCounts: Double*): InMemoryDqStorage = {
    val storage = new InMemoryDqStorage
    previousRowCounts.zipWithIndex.foreach { case (count, idx) => storage.put(
      jobId, MetricKind.Regular, "row_count", referenceDate.getUtcTsWithOffset((idx + 1).days),
      MetricValue("ROW_COUNT", count, None)
    )}
    storage
  }

  /** Loads the latest row count that storage holds as it is seen from the day after the run. */
  private def latestRowCount(storage: DqStorage): Seq[MetricRecord] = storage
    .history(jobId, referenceDate.setTo(referenceDate.getUtcTsWithOffset(-1.day)))
    .load("row_count", MetricKind.Regular, LastRecords(1))

  "DQBatchJob" must {

    "evaluate trend checks over metric history from DQ Storage" in {
      job(storageWith(3, 3, 3)).run.map(_.checks.map(_.status)) shouldEqual Right(Seq("Success"))
      job(storageWith(10, 10, 10)).run.map(_.checks.map(_.status)) shouldEqual Right(Seq("Failure"))
      job(storageWith()).run.map(_.checks.map(_.status)) shouldEqual Right(Seq("Error"))
    }

    "save results into DQ Storage" in {
      val storage = storageWith(3, 3, 3)
      job(storage).run.isRight shouldEqual true

      latestRowCount(storage) shouldEqual
        Seq(MetricRecord(referenceDate.getUtcTS, Seq(MetricValue("ROW_COUNT", 3.0, None))))
    }

    "skip trend checks when results are not kept" in {
      val results = job(NoDqStorage).run

      results.map(_.checks) shouldEqual Right(Seq.empty)
      results.map(_.regularMetrics.map(_.result)) shouldEqual Right(Seq(3.0))
    }

    "fail when results of some kind are not saved" in {
      val storage = new InMemoryDqStorage {
        override def save(results: ResultSet,
                          prepareErrors: Seq[ResultMetricError] => Seq[ResultMetricError]): Seq[SaveOutcome] =
          super.save(results, prepareErrors) :+ SaveOutcome("checks", Failure(new RuntimeException("disk is full")))
      }

      val results = job(storage).run

      results.isLeft shouldEqual true
      results.left.exists(_.exists(_.contains("disk is full"))) shouldEqual true
    }

    "migrate DQ Storage before the run only when it is asked to" in {
      var migrations = 0
      val storage = new InMemoryDqStorage {
        override def migrate(): String = {
          migrations += 1
          super.migrate()
        }
      }

      job(storage).run.isRight shouldEqual true
      migrations shouldEqual 0

      job(storage, settings.copy(doMigration = true)).run.isRight shouldEqual true
      migrations shouldEqual 1
    }

    "not run when DQ Storage migration fails" in {
      val storage = new InMemoryDqStorage {
        override def migrate(): String = throw new UnsupportedOperationException("cannot migrate")
      }

      val results = job(storage, settings.copy(doMigration = true)).run

      results.left.exists(_.exists(_.contains("cannot migrate"))) shouldEqual true
      latestRowCount(storage) shouldEqual Seq.empty
    }
  }
}
