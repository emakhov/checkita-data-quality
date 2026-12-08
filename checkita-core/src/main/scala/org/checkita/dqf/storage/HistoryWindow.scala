package org.checkita.dqf.storage

import org.checkita.dqf.config.Enums.TrendCheckRule

import scala.concurrent.duration.{Duration, FiniteDuration}
import scala.util.Try

/**
 * The slice of metric history that a trend check or trend metric reads.
 *
 * History window always ends before the reference date of the current run:
 * results of the current run are never a part of the window.
 */
sealed trait HistoryWindow

object HistoryWindow {

  /**
   * Window over the last records, where a record is the result of a metric for one reference date.
   *
   * @param count  Number of records in the window.
   * @param offset Number of the latest records to skip before the window starts.
   */
  final case class LastRecords(count: Int, offset: Int = 0) extends HistoryWindow {
    require(count >= 0 && offset >= 0, "History window requires non-negative number of records and offset.")
  }

  /**
   * Window over a duration back from the reference date.
   *
   * @param size   Duration of the window.
   * @param offset Duration to step back from the reference date before the window starts.
   */
  final case class LastDuration(size: FiniteDuration, offset: FiniteDuration = Duration.Zero) extends HistoryWindow {
    require(size >= Duration.Zero && offset >= Duration.Zero, "History window requires non-negative durations.")
  }

  private def parseCount(value: String): Either[String, Int] =
    Try(value.toInt).toOption.filter(_ >= 0).toRight(s"'$value' is not a non-negative integer")

  private def parseDuration(value: String): Either[String, FiniteDuration] =
    Try(Duration(value)).toOption
      .collect { case d: FiniteDuration if d >= Duration.Zero => d }
      .toRight(s"'$value' is not a valid non-negative duration")

  /**
   * Parses history window from the way it is written in job configuration.
   * This is the only place where window size and window offset strings are interpreted:
   *   - for `record` rule both must be non-negative integers;
   *   - for `datetime` rule both must be valid non-negative durations.
   *
   * @param rule   Rule that tells how to read window size and offset.
   * @param size   Window size as written in job configuration.
   * @param offset Optional window offset as written in job configuration.
   * @return Either history window or a message explaining why it cannot be built.
   */
  def parse(rule: TrendCheckRule, size: String, offset: Option[String]): Either[String, HistoryWindow] = rule match {
    case TrendCheckRule.Record => for {
      count <- parseCount(size)
      skip <- offset.map(parseCount).getOrElse(Right(0))
    } yield LastRecords(count, skip)
    case TrendCheckRule.Datetime => for {
      duration <- parseDuration(size)
      skip <- offset.map(parseDuration).getOrElse(Right(Duration.Zero))
    } yield LastDuration(duration, skip)
  }

  /**
   * Builds history window from the way it is written in job configuration.
   *
   * @throws IllegalArgumentException when window size or offset do not comply with the rule.
   */
  def apply(rule: TrendCheckRule, size: String, offset: Option[String]): HistoryWindow =
    parse(rule, size, offset).fold(
      msg => throw new IllegalArgumentException(
        s"Unable to build history window for rule '${rule.entryName}': $msg."
      ),
      identity
    )
}
