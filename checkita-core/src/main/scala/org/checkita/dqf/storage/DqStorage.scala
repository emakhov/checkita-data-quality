package org.checkita.dqf.storage

import org.apache.hadoop.fs.FileSystem
import org.apache.spark.sql.SparkSession
import org.checkita.dqf.config.appconf.StorageConfig
import org.checkita.dqf.storage.Adapters.{FileDqStorage, HiveDqStorage, JdbcDqStorage}
import org.checkita.dqf.storage.Connections._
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
 *
 * Everything that works with stored results does it through the operations of this trait.
 * Absence of storage is a storage as well: see [[NoDqStorage]].
 */
trait DqStorage {

  /**
   * Whether this storage keeps results at all.
   * When it does not, there is no metric history: trend metrics and trend checks cannot be calculated.
   */
  def keepsResults: Boolean = true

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

  /**
   * Brings storage structure up to date with the current version of the application.
   *
   * @return Status message of the migration.
   * @throws UnsupportedOperationException when storage does not support migrations.
   */
  def migrate(): String

  /**
   * Releases resources held by storage. Storage must not be used after it is closed.
   */
  def close(): Unit
}

object DqStorage {

  /**
   * Builds DQ Storage for the given configuration.
   *
   * @param config Storage configuration. When it is absent then results are not kept.
   * @param spark  Implicit spark session object
   * @param fs     Implicit hadoop filesystem object
   * @return DQ Storage
   */
  def apply(config: Option[StorageConfig])(implicit spark: SparkSession, fs: FileSystem): DqStorage =
    config.map(DqStorageConnection(_)) match {
      case Some(fileConnection: DqStorageFileConnection) => new FileDqStorage(fileConnection, spark, fs)
      case Some(hiveConnection: DqStorageHiveConnection) => new HiveDqStorage(hiveConnection, spark)
      case Some(jdbcConnection: DqStorageJdbcConnection) => new JdbcDqStorage(jdbcConnection)
      case None => NoDqStorage
    }
}

/**
 * DQ Storage of an application that runs without storage configuration: results are not kept.
 */
object NoDqStorage extends DqStorage {
  override val keepsResults: Boolean = false

  def history(jobId: String, referenceDate: EnrichedDT): MetricHistory = MetricHistory.unavailable

  def save(results: ResultSet,
           prepareErrors: Seq[ResultMetricError] => Seq[ResultMetricError]): Seq[SaveOutcome] = Seq.empty

  def migrate(): String = "No migration was run since there is no connection to results storage."

  def close(): Unit = ()
}
