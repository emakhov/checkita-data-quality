package org.checkita.dqf.storage

import org.checkita.dqf.core.Results.ResultType

import java.sql.Timestamp

/**
 * Kind of metric which history is kept in DQ Storage.
 */
sealed trait MetricKind

object MetricKind {
  case object Regular extends MetricKind
  case object Composed extends MetricKind

  /**
   * Finds metric kind for the given result type.
   *
   * @param resultType Type of metric result.
   * @return Metric kind or None if history is not kept for results of this type.
   */
  def of(resultType: ResultType): Option[MetricKind] = resultType match {
    case ResultType.RegularMetric => Some(Regular)
    case ResultType.ComposedMetric => Some(Composed)
    case _ => None
  }
}

/**
 * One value of a metric result.
 *
 * @param metricName       Name of the metric that yielded the value.
 * @param result           Metric result. NaN results are kept as they were stored.
 * @param additionalResult Additional metric result.
 */
final case class MetricValue(metricName: String, result: Double, additionalResult: Option[String])

/**
 * Result of one metric for one reference date.
 * Metrics that yield several values per run (such as TopN) still have one record per reference date.
 *
 * @param referenceDate Reference date of the result.
 * @param values        Values of the result ordered by metric name.
 */
final case class MetricRecord(referenceDate: Timestamp, values: Seq[MetricValue])

object MetricRecord {
  /**
   * Selects results that can be used in calculations: the ones that are not NaN.
   *
   * @param records Records of metric history.
   * @return Usable results along with their reference dates.
   */
  def usableResults(records: Seq[MetricRecord]): Seq[(Timestamp, Double)] = for {
    record <- records
    value <- record.values if !value.result.isNaN
  } yield record.referenceDate -> value.result
}

/**
 * Past results of metrics of one job as they are seen from one reference date.
 */
trait MetricHistory {

  /**
   * Loads history of a metric.
   *
   * @param metricId Metric ID.
   * @param kind     Kind of the metric.
   * @param window   History window to load.
   * @return Records that fall into the window: the latest one goes first.
   *         Empty sequence is returned when there are no records in the window.
   */
  def load(metricId: String, kind: MetricKind, window: HistoryWindow): Seq[MetricRecord]
}

object MetricHistory {

  /**
   * Metric history of a job that runs without DQ Storage: nothing can be loaded from it.
   */
  val unavailable: MetricHistory = new MetricHistory {
    def load(metricId: String, kind: MetricKind, window: HistoryWindow): Seq[MetricRecord] =
      throw new IllegalStateException(
        "Unable to load metric history: it is required to have a valid connection to results storage."
      )
  }
}
