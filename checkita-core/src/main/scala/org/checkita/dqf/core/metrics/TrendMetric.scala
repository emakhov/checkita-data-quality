package org.checkita.dqf.core.metrics

import org.checkita.dqf.core.metrics.trend.TrendMetricModel
import org.checkita.dqf.storage.HistoryWindow

/**
 * Base class for trend metrics.
 * All trend metrics must have defined following:
 *   - metric ID
 *   - metric name
 *   - lookup metric ID: metric which results will be pulled from DQ storage
 *   - model used to predict metric value based on historical metric results
 *   - history window to pull historical results of lookup metric
 */
trait TrendMetric {
  val metricId: String
  val metricName: MetricName
  val lookupMetricId: String
  val model: TrendMetricModel
  def window: HistoryWindow
}
