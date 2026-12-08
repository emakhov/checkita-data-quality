package org.checkita.dqf.storage

import org.checkita.dqf.storage.HistoryWindow.{LastDuration, LastRecords}
import org.checkita.dqf.storage.Models.{MetricResult, ResultMetricError, ResultSet}
import org.checkita.dqf.utils.EnrichedDT

import java.sql.Timestamp
import scala.util.{Success, Try}

/**
 * DQ Storage that keeps results in memory.
 * Serves as a storage for tests that need metric history but neither Spark nor a database.
 *
 * @param saveErrors Whether metric errors are saved.
 */
class InMemoryDqStorage(saveErrors: Boolean = false) extends DqStorage {

  private case class Key(jobId: String, kind: MetricKind, metricId: String, referenceDate: Timestamp, metricName: String)

  private var results: Map[Key, MetricValue] = Map.empty

  /**
   * Puts a record into storage. Values with the same metric name replace the ones put before.
   *
   * @param jobId         Job ID.
   * @param kind          Kind of the metric.
   * @param metricId      Metric ID.
   * @param referenceDate Reference date of the record.
   * @param values        Values of the record.
   * @return This storage.
   */
  def put(jobId: String,
          kind: MetricKind,
          metricId: String,
          referenceDate: Timestamp,
          values: MetricValue*): InMemoryDqStorage = synchronized {
    results = results ++ values.map(v => Key(jobId, kind, metricId, referenceDate, v.metricName) -> v)
    this
  }

  private def putAll(kind: MetricKind, metricResults: Seq[MetricResult]): String = {
    metricResults.foreach(r => put(
      r.jobId, kind, r.metricId, r.referenceDate, MetricValue(r.metricName, r.result, r.additionalResult)
    ))
    s"Kept ${metricResults.size} results in memory."
  }

  def save(results: ResultSet,
           prepareErrors: Seq[ResultMetricError] => Seq[ResultMetricError]): Seq[SaveOutcome] = Seq(
    SaveOutcome("regular metrics", Try(putAll(MetricKind.Regular, results.regularMetrics))),
    SaveOutcome("composed metrics", Try(putAll(MetricKind.Composed, results.composedMetrics))),
    SaveOutcome("trend metrics", Success("Trend metric results are not kept in memory.")),
    SaveOutcome("load checks", Success("Load check results are not kept in memory.")),
    SaveOutcome("checks", Success("Check results are not kept in memory.")),
    SaveOutcome("job state", Success("Job state is not kept in memory.")),
    SaveOutcome("metric errors",
      if (saveErrors) Try(s"Prepared ${prepareErrors(results.metricErrors).size} metric errors.")
      else Success("Metric errors are not saved.")
    )
  )

  /** There is nothing to migrate in memory. */
  def migrate(): String = "Success"

  /** Results are kept after storage is closed in order tests could inspect them. */
  def close(): Unit = ()

  def history(jobId: String, referenceDate: EnrichedDT): MetricHistory = new MetricHistory {
    def load(metricId: String, kind: MetricKind, window: HistoryWindow): Seq[MetricRecord] = {
      val records = results.toSeq
        .collect { case (k, v) if k.jobId == jobId && k.kind == kind && k.metricId == metricId => k.referenceDate -> v }
        .groupBy { case (date, _) => date }.toSeq
        .map { case (date, values) => MetricRecord(date, values.map(_._2).sortBy(_.metricName)) }
        .sortBy(record => -record.referenceDate.getTime)

      window match {
        case LastRecords(count, offset) =>
          records.filter(_.referenceDate.before(referenceDate.getUtcTS)).slice(offset, offset + count)
        case LastDuration(size, offset) =>
          val from = referenceDate.getUtcTsWithOffset(size + offset)
          val until = referenceDate.getUtcTsWithOffset(offset)
          records.filter(r => !r.referenceDate.before(from) && r.referenceDate.before(until))
      }
    }
  }
}
