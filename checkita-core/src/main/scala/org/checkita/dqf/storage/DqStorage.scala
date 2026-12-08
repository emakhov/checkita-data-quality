package org.checkita.dqf.storage

import org.checkita.dqf.utils.EnrichedDT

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
}
