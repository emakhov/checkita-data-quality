package org.checkita.dqf.core.checks.trend

import org.checkita.dqf.config.Enums.TrendCheckRule
import org.checkita.dqf.storage.HistoryWindow

/**
 * Trait with history window definitions for trend checks.
 * Window size and offset are kept as they are written in job configuration
 * in order to render them in check messages.
 */
trait WindowParams {

  val rule: TrendCheckRule
  val windowSize: String
  val windowOffset: Option[String]

  /**
   * History window to load.
   * @throws IllegalArgumentException when window size or offset do not comply with the rule.
   */
  lazy val window: HistoryWindow = HistoryWindow(rule, windowSize, windowOffset)

  def windowString: Option[String] = rule match {
    case TrendCheckRule.Record =>
      val windowMsg = s" over $windowSize records back"
      val offsetMsg = windowOffset.map(n => s" with offset of $n records back").getOrElse("")
      Some(windowMsg + offsetMsg + " from last record")
    case TrendCheckRule.Datetime =>
      val windowMsg = s" over duration of $windowSize back"
      val offsetMsg = windowOffset.map(d => s" with duration offset of $d back").getOrElse("")
      Some(windowMsg + offsetMsg + " from referenceDate")
  }
}
