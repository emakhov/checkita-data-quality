package org.checkita.dqf.storage

import org.checkita.dqf.storage.Models.{ResultMetricError, ResultSet}
import org.checkita.dqf.utils.EnrichedDT

import scala.util.Try

/**
 * Outcome of saving results of one kind.
 *
 * @param resultKind Kind of results, e.g. "regular metrics" or "checks".
 * @param status     Either a status message of successful save or an error that occurred.
 */
final case class SaveOutcome(resultKind: String, status: Try[String])

/**
 * Data Quality Storage: the place where results of a job are kept between runs.
 */
trait DqStorage {

  /**
   * Gets history of metrics of the given job as it is seen from the given reference date.
   *
   * @param jobId         Job ID.
   * @param referenceDate Reference date of the current run: history ends before this date.
   * @return Metric history of the job.
   */
  def history(jobId: String, referenceDate: EnrichedDT): MetricHistory

  /**
   * Saves result set of a job run. Results that were saved before
   * for the same job and reference date are replaced.
   *
   * Results of each kind are saved independently:
   * failure to save results of one kind does not prevent saving of the others.
   * Storage itself decides whether metric errors are saved.
   *
   * @param results       Result set to save.
   * @param prepareErrors Prepares metric errors for saving, e.g. encrypts them.
   *                      It is called only when storage is going to save metric errors.
   * @return Outcome of saving results of each kind.
   */
  def save(results: ResultSet,
           prepareErrors: Seq[ResultMetricError] => Seq[ResultMetricError] = identity): Seq[SaveOutcome]
}
