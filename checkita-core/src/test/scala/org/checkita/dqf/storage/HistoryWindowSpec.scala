package org.checkita.dqf.storage

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import org.checkita.dqf.config.Enums.TrendCheckRule
import org.checkita.dqf.storage.HistoryWindow.{LastDuration, LastRecords}

import scala.concurrent.duration._

class HistoryWindowSpec extends AnyWordSpec with Matchers {

  "HistoryWindow" must {

    "be a number of records when rule is 'record'" in {
      HistoryWindow.parse(TrendCheckRule.Record, "7", None) shouldEqual Right(LastRecords(7))
      HistoryWindow.parse(TrendCheckRule.Record, "7", Some("3")) shouldEqual Right(LastRecords(7, 3))
      HistoryWindow.parse(TrendCheckRule.Record, "0", Some("0")) shouldEqual Right(LastRecords(0))
    }

    "be a duration when rule is 'datetime'" in {
      HistoryWindow.parse(TrendCheckRule.Datetime, "7d", None) shouldEqual Right(LastDuration(7.days))
      HistoryWindow.parse(TrendCheckRule.Datetime, "36 hours", Some("3d")) shouldEqual
        Right(LastDuration(36.hours, 3.days))
      HistoryWindow.parse(TrendCheckRule.Datetime, "0s", Some("0s")) shouldEqual Right(LastDuration(Duration.Zero))
    }

    "not be built when window size or offset do not comply with the rule" in {
      val invalid: Seq[(TrendCheckRule, String, Option[String])] = Seq(
        (TrendCheckRule.Record, "7d", None),
        (TrendCheckRule.Record, "7", Some("3d")),
        (TrendCheckRule.Record, "-1", None),
        (TrendCheckRule.Record, "7", Some("-1")),
        (TrendCheckRule.Record, "seven", None),
        (TrendCheckRule.Datetime, "7", None),
        (TrendCheckRule.Datetime, "7d", Some("3")),
        (TrendCheckRule.Datetime, "-7d", None),
        (TrendCheckRule.Datetime, "7d", Some("-3d")),
        (TrendCheckRule.Datetime, "Inf", None)
      )

      invalid.foreach { case (rule, size, offset) =>
        HistoryWindow.parse(rule, size, offset).isLeft shouldEqual true
        an[IllegalArgumentException] should be thrownBy HistoryWindow(rule, size, offset)
      }
    }
  }
}
