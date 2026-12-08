package org.checkita.dqf.storage

import org.checkita.dqf.storage.HistoryWindow.{LastDuration, LastRecords}
import org.checkita.dqf.utils.EnrichedDT

import java.sql.Timestamp

/**
 * DQ Storage that keeps results in memory.
 * Serves as a storage for tests that need metric history but neither Spark nor a database.
 */
class InMemoryDqStorage extends DqStorage {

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
