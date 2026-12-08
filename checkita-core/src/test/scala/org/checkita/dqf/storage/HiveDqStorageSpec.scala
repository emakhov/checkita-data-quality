package org.checkita.dqf.storage

import eu.timepit.refined.api.Refined
import org.apache.spark.sql.{Encoder, Encoders}
import org.checkita.dqf.Common.{fs, spark}
import org.checkita.dqf.config.Enums.DQStorageType
import org.checkita.dqf.config.appconf.StorageConfig
import org.checkita.dqf.connections.IntegrationTestTag
import org.checkita.dqf.storage.Models._
import org.checkita.dqf.utils.Common.camelToSnakeCase

import java.io.File
import java.nio.file.Files
import java.util.UUID

/**
 * Runs DQ Storage contract against Hive storage that uses embedded metastore of the test spark session.
 *
 * All tests of this spec are integration ones: they are excluded from the default `sbt test` run
 * since embedded metastore is slow to start and creates its database within working directory.
 */
class HiveDqStorageSpec extends DqStorageContract {

  protected def storageName: String = "Hive DQ Storage"

  override protected def supportsMigration: Boolean = false

  override def tags: Map[String, Set[String]] = testNames.map(_ -> Set(IntegrationTestTag.name)).toMap

  /** Results tables as Hive storage expects them: partitioned by job ID with columns named in snake case. */
  private val tables: Seq[(String, Encoder[_])] = Seq(
    "results_metric_regular" -> Encoders.product[ResultMetricRegular],
    "results_metric_composed" -> Encoders.product[ResultMetricComposed],
    "results_metric_trend" -> Encoders.product[ResultMetricTrend],
    "results_metric_error" -> Encoders.product[ResultMetricError],
    "results_check_load" -> Encoders.product[ResultCheckLoad],
    "results_check" -> Encoders.product[ResultCheck],
    "job_state" -> Encoders.product[JobState]
  )

  private def createTable(schema: String, table: String, encoder: Encoder[_]): Unit = {
    val columns = encoder.schema.fields
      .map(f => camelToSnakeCase(f.name) -> f.dataType.sql)
      .filter { case (name, _) => name != "job_id" }
      .map { case (name, dataType) => s"$name $dataType" }

    spark.sql(
      s"CREATE TABLE $schema.$table (${columns.mkString(", ")}) PARTITIONED BY (job_id STRING) STORED AS PARQUET"
    )
  }

  private def delete(file: File): Unit = {
    Option(file.listFiles()).toSeq.flatten.foreach(delete)
    file.delete()
  }

  protected def withStorage(saveErrors: Boolean)(test: DqStorage => Any): Unit = {
    val schema = "dq_contract_" + UUID.randomUUID().toString.replace("-", "")
    val dir = Files.createTempDirectory("dq-storage-contract")
    spark.sql(s"CREATE DATABASE $schema LOCATION '${dir.toUri}'")
    try {
      tables.foreach { case (table, encoder) => createTable(schema, table, encoder) }
      val config = StorageConfig(
        DQStorageType.Hive, Refined.unsafeApply(dir.toString), None, None, Some(Refined.unsafeApply(schema)), saveErrors
      )
      val storage = DqStorage(Some(config))
      try test(storage) finally storage.close()
    } finally {
      spark.sql(s"DROP DATABASE IF EXISTS $schema CASCADE")
      delete(dir.toFile)
    }
  }
}
