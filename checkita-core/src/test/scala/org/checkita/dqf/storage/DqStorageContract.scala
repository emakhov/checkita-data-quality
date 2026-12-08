package org.checkita.dqf.storage

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import org.checkita.dqf.Common.settings
import org.checkita.dqf.storage.HistoryWindow.{LastDuration, LastRecords}
import org.checkita.dqf.storage.Models._
import org.checkita.dqf.utils.EnrichedDT

import java.sql.Timestamp
import scala.concurrent.duration._

/**
 * Contract that every DQ Storage must comply with.
 * Each adapter runs this contract against its own fresh storage.
 */
trait DqStorageContract extends AnyWordSpec with Matchers {

  /** Name of the storage under test. */
  protected def storageName: String

  /** Whether storage is able to keep NaN metric results. */
  protected def keepsNaN: Boolean = true

  /**
   * Runs test against fresh storage that holds given metric results.
   *
   * @param regular  Regular metric results that storage should hold.
   * @param composed Composed metric results that storage should hold.
   * @param test     Test to run.
   */
  protected def withStorage(regular: Seq[ResultMetricRegular] = Seq.empty,
                            composed: Seq[ResultMetricComposed] = Seq.empty)
                           (test: DqStorage => Any): Unit

  protected val jobId: String = "contract_job"
  protected val referenceDate: EnrichedDT = settings.referenceDateTime

  /** Reference date that is given number of days before the reference date of the current run. */
  protected def daysBack(days: Int): Timestamp = referenceDate.getUtcTsWithOffset(days.days)

  protected def regular(metricId: String,
                        days: Int,
                        result: Double,
                        metricName: String = "ROW_COUNT",
                        additionalResult: Option[String] = None,
                        job: String = jobId): ResultMetricRegular = ResultMetricRegular(
    job, metricId, metricName, None, None, "[\"source\"]", None, None,
    result, additionalResult, daysBack(days), referenceDate.getUtcTS
  )

  protected def composed(metricId: String, days: Int, result: Double): ResultMetricComposed = ResultMetricComposed(
    jobId, metricId, "COMPOSED", None, None, "[\"source\"]", "$a / $b",
    result, None, daysBack(days), referenceDate.getUtcTS
  )

  /** Single-valued record as it is expected to be loaded from storage. */
  protected def record(days: Int, result: Double, metricName: String = "ROW_COUNT"): MetricRecord =
    MetricRecord(daysBack(days), Seq(MetricValue(metricName, result, None)))

  /** Results of `row_count` metric: one per day starting from tomorrow and going ten days back. */
  private val rowCounts: Seq[ResultMetricRegular] = (-1 to 10).map(days => regular("row_count", days, 100 + days))

  private def history(storage: DqStorage): MetricHistory = storage.history(jobId, referenceDate)

  storageName must {

    "return empty metric history when nothing is saved" in withStorage() { storage =>
      history(storage).load("row_count", MetricKind.Regular, LastRecords(3)) shouldEqual Seq.empty
      history(storage).load("row_count", MetricKind.Composed, LastDuration(3.days)) shouldEqual Seq.empty
    }

    "load last records that precede reference date starting from the latest one" in withStorage(rowCounts) { storage =>
      history(storage).load("row_count", MetricKind.Regular, LastRecords(3)) shouldEqual
        Seq(record(1, 101), record(2, 102), record(3, 103))
    }

    "skip the latest records when history window has an offset" in withStorage(rowCounts) { storage =>
      history(storage).load("row_count", MetricKind.Regular, LastRecords(3, 2)) shouldEqual
        Seq(record(3, 103), record(4, 104), record(5, 105))
    }

    "load fewer records than requested when history is short" in withStorage(rowCounts) { storage =>
      history(storage).load("row_count", MetricKind.Regular, LastRecords(5, 8)) shouldEqual
        Seq(record(9, 109), record(10, 110))
      history(storage).load("row_count", MetricKind.Regular, LastRecords(5, 10)) shouldEqual Seq.empty
      history(storage).load("row_count", MetricKind.Regular, LastRecords(0)) shouldEqual Seq.empty
    }

    "load records within duration back from reference date" in withStorage(rowCounts) { storage =>
      // window start is inclusive while reference date itself is never a part of the window:
      history(storage).load("row_count", MetricKind.Regular, LastDuration(3.days)) shouldEqual
        Seq(record(1, 101), record(2, 102), record(3, 103))
      history(storage).load("row_count", MetricKind.Regular, LastDuration(36.hours)) shouldEqual
        Seq(record(1, 101))
    }

    "step back from reference date when duration window has an offset" in withStorage(rowCounts) { storage =>
      history(storage).load("row_count", MetricKind.Regular, LastDuration(3.days, 2.days)) shouldEqual
        Seq(record(3, 103), record(4, 104), record(5, 105))
    }

    "see history from the reference date it is asked for" in withStorage(rowCounts) { storage =>
      val earlier = storage.history(jobId, referenceDate.setTo(daysBack(4)))
      earlier.load("row_count", MetricKind.Regular, LastRecords(2)) shouldEqual
        Seq(record(5, 105), record(6, 106))
      earlier.load("row_count", MetricKind.Regular, LastDuration(2.days)) shouldEqual
        Seq(record(5, 105), record(6, 106))
    }

    "keep all values of the same reference date in one record" in {
      val topN = for {
        days <- 1 to 3
        rank <- 1 to 3
      } yield regular("top_values", days, rank * 0.1, s"TOP_N_$rank", Some(s"value_${days}_$rank"))

      def topRecord(days: Int): MetricRecord = MetricRecord(daysBack(days), (1 to 3).map(rank =>
        MetricValue(s"TOP_N_$rank", rank * 0.1, Some(s"value_${days}_$rank"))
      ))

      withStorage(topN) { storage =>
        history(storage).load("top_values", MetricKind.Regular, LastRecords(1)) shouldEqual Seq(topRecord(1))
        history(storage).load("top_values", MetricKind.Regular, LastRecords(2, 1)) shouldEqual
          Seq(topRecord(2), topRecord(3))
        history(storage).load("top_values", MetricKind.Regular, LastDuration(2.days)) shouldEqual
          Seq(topRecord(1), topRecord(2))
      }
    }

    "load history of the requested metric only" in withStorage(
      regular = rowCounts ++ Seq(
        regular("other_metric", 1, 1),
        regular("row_count", 1, 2, job = "other_job"),
        regular("shared_id", 1, 3)
      ),
      composed = Seq(composed("shared_id", 1, 4), composed("ratio", 1, 0.5), composed("ratio", 2, 0.6))
    ) { storage =>
      history(storage).load("row_count", MetricKind.Regular, LastRecords(1)) shouldEqual Seq(record(1, 101))
      history(storage).load("shared_id", MetricKind.Regular, LastRecords(5)) shouldEqual Seq(record(1, 3))
      history(storage).load("shared_id", MetricKind.Composed, LastRecords(5)) shouldEqual
        Seq(record(1, 4, "COMPOSED"))
      history(storage).load("ratio", MetricKind.Composed, LastDuration(5.days)) shouldEqual
        Seq(record(1, 0.5, "COMPOSED"), record(2, 0.6, "COMPOSED"))
      history(storage).load("ratio", MetricKind.Regular, LastRecords(5)) shouldEqual Seq.empty
    }

    "keep NaN results in metric history and count them as records" in {
      assume(keepsNaN, s"$storageName is not able to keep NaN results.")

      val results = Seq(regular("avg", 1, 1.0), regular("avg", 2, Double.NaN), regular("avg", 3, 3.0))

      withStorage(results) { storage =>
        val records = history(storage).load("avg", MetricKind.Regular, LastRecords(2))
        records.map(_.referenceDate) shouldEqual Seq(daysBack(1), daysBack(2))
        records.last.values.head.result.isNaN shouldEqual true
        MetricRecord.usableResults(records) shouldEqual Seq(daysBack(1) -> 1.0)
      }
    }
  }
}
