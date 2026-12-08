package org.checkita.dqf.core.checks.trend

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import org.checkita.dqf.Common.settings
import org.checkita.dqf.core.CalculatorStatus
import org.checkita.dqf.core.checks.CommonChecksVals.metricResults
import org.checkita.dqf.storage.{InMemoryDqStorage, MetricHistory, MetricKind, MetricValue}

import scala.concurrent.duration._

class TopNRankCheckCalculatorSpec extends AnyWordSpec with Matchers {

  private val jobId = "top_n_job"

  /** Builds metric history that holds top values of `metric5` for previous days: the latest day goes first. */
  private def historyOf(previousTopValues: Seq[String]*): MetricHistory = {
    val storage = new InMemoryDqStorage
    previousTopValues.zipWithIndex.foreach { case (topValues, idx) => storage.put(
      jobId, MetricKind.Regular, "metric5", settings.referenceDateTime.getUtcTsWithOffset((idx + 1).days),
      topValues.zipWithIndex.map { case (v, rank) => MetricValue(s"TOP_N_${rank + 1}", 1.0 / (rank + 1), Some(v)) }: _*
    )}
    storage.history(jobId, settings.referenceDateTime)
  }

  private def status(targetNumber: Int, threshold: Double, baseMetric: String = "metric5")
                    (implicit history: MetricHistory): CalculatorStatus =
    TopNRankCheckCalculator("top_n_rank_check", baseMetric, targetNumber, threshold).run(metricResults).status

  "TopNRankCheckCalculator" must {

    // current top values of metric5 are: VALUE1, VALUE2, VALUE3

    "compare current top values with the ones of the previous record" in {
      implicit val history: MetricHistory = historyOf(
        Seq("VALUE1", "VALUE2", "VALUE4"), // Jacquard distance to current values is 1 - 2/4 = 0.5
        Seq("VALUE7", "VALUE8", "VALUE9")
      )
      status(3, 0.5) shouldEqual CalculatorStatus.Success
      status(3, 0.49) shouldEqual CalculatorStatus.Failure
    }

    "pass when top values did not change" in {
      implicit val history: MetricHistory = historyOf(Seq("VALUE3", "VALUE1", "VALUE2"))
      status(3, 0.0) shouldEqual CalculatorStatus.Success
    }

    "consider only target number of previous top values" in {
      implicit val history: MetricHistory = historyOf(Seq("VALUE1", "VALUE2", "VALUE4"))
      // previous values are limited to VALUE1 and VALUE2: distance is 1 - 2/3
      status(2, 0.34) shouldEqual CalculatorStatus.Success
      status(2, 0.33) shouldEqual CalculatorStatus.Failure
    }

    "return error status when there is no history or metric is not a TopN one" in {
      status(3, 0.5)(historyOf()) shouldEqual CalculatorStatus.Error
      status(3, 0.5)(MetricHistory.unavailable) shouldEqual CalculatorStatus.Error
      status(3, 0.5, "metric1")(historyOf(Seq("VALUE1"))) shouldEqual CalculatorStatus.Error
      status(3, 0.5, "metric7")(historyOf(Seq("VALUE1"))) shouldEqual CalculatorStatus.Error
    }
  }
}
