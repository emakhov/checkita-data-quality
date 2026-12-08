package org.checkita.dqf.storage

import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.sql._
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.{col, dense_rank, lit, row_number}
import org.apache.spark.sql.types.{StructField, StructType}
import org.checkita.dqf.config.Enums.DQStorageType
import org.checkita.dqf.storage.Connections._
import org.checkita.dqf.storage.HistoryWindow.{LastDuration, LastRecords}
import org.checkita.dqf.storage.Models._
import org.checkita.dqf.utils.Common.camelToSnakeCase
import org.checkita.dqf.utils.EnrichedDT
import slick.jdbc._

import java.sql.Timestamp
import java.util.concurrent.Executors
import scala.concurrent.duration.Duration
import scala.concurrent.{Await, ExecutionContext, ExecutionContextExecutor, Future}
import scala.reflect.runtime.universe._
import scala.util.{Success, Try}

object Managers {
  
  sealed abstract class DqStorageManager extends DqStorage {
    protected val ds: DqStorageConnection
    val tables: Tables
    protected def saveErrors: Boolean = ds.config.saveErrorsToStorage

    /**
     * Gets boundaries of the history window defined by duration.
     *
     * @param referenceDate Reference date of the current run.
     * @param window        History window.
     * @return Timestamps to load records from (inclusive) and until (exclusive).
     */
    protected def getTimeWindow(referenceDate: EnrichedDT, window: LastDuration): (Timestamp, Timestamp) = {
      val untilDT = referenceDate.getUtcTsWithOffset(window.offset)
      val fromDT = referenceDate.getUtcTsWithOffset(window.size + window.offset)
      (fromDT, untilDT)
    }

    /**
     * Groups stored metric results into records: one record per reference date, the latest one goes first.
     */
    private def toRecords(results: Seq[MetricResult]): Seq[MetricRecord] =
      results.groupBy(_.referenceDate).toSeq
        .sortBy { case (referenceDate, _) => -referenceDate.getTime }
        .map { case (referenceDate, values) => MetricRecord(
          referenceDate,
          values.sortBy(_.metricName).map(v => MetricValue(v.metricName, v.result, v.additionalResult))
        )}

    /**
     * Saves results of one type. Existing results with the same unique fields are replaced.
     *
     * @param results Sequence of results to save.
     * @param ops     Implicit table extension methods used to find the table that matches the result type.
     * @tparam R Type of results to save.
     * @return Status message of the save.
     */
    protected def saveResults[R <: DQEntity : TypeTag](results: Seq[R])(implicit ops: tables.DQTableOps[R]): String

    def save(results: ResultSet,
             prepareErrors: Seq[ResultMetricError] => Seq[ResultMetricError]): Seq[SaveOutcome] = {
      import tables.TableImplicits._

      Seq(
        SaveOutcome("regular metrics", Try(saveResults(results.regularMetrics))),
        SaveOutcome("composed metrics", Try(saveResults(results.composedMetrics))),
        SaveOutcome("trend metrics", Try(saveResults(results.trendMetrics))),
        SaveOutcome("load checks", Try(saveResults(results.loadChecks))),
        SaveOutcome("checks", Try(saveResults(results.checks))),
        SaveOutcome("job state", Try(saveResults(Seq(results.jobConfig)))),
        SaveOutcome("metric errors",
          if (saveErrors) Try(saveResults(prepareErrors(results.metricErrors)))
          else Success(
            "Metric errors are not saved to storage as per application configuration. " +
              "Set parameter `saveErrorsToStorage` to `true` in order to save them."
          )
        )
      )
    }

    /**
     * Loads stored results of a metric that fall into history window.
     *
     * @param jobId         Job ID.
     * @param metricId      Metric ID.
     * @param referenceDate Reference date of the current run.
     * @param window        History window.
     * @param ops           Implicit table extension methods used to find the table that matches the result type.
     * @tparam R Type of metric results to load.
     * @return Stored metric results. All results of a reference date are loaded if that date is within the window.
     */
    protected def loadMetricResults[R <: MetricResult : TypeTag](jobId: String,
                                                                 metricId: String,
                                                                 referenceDate: EnrichedDT,
                                                                 window: HistoryWindow)
                                                                (implicit ops: tables.DQTableOps[R]): Seq[R]

    def history(jobId: String, referenceDate: EnrichedDT): MetricHistory = new MetricHistory {
      import tables.TableImplicits._

      def load(metricId: String, kind: MetricKind, window: HistoryWindow): Seq[MetricRecord] = {
        val results: Seq[MetricResult] = kind match {
          case MetricKind.Regular => loadMetricResults[ResultMetricRegular](jobId, metricId, referenceDate, window)
          case MetricKind.Composed => loadMetricResults[ResultMetricComposed](jobId, metricId, referenceDate, window)
        }
        toRecords(results)
      }
    }

    def getConnection: DqStorageConnection
    def close(): Unit
  }
  object DqStorageManager {
    def apply(ds: DqStorageConnection)(implicit spark: SparkSession,
                                       fs: FileSystem): DqStorageManager = ds match {
      case fileConnection: DqStorageFileConnection => new DqFileStorageManager(fileConnection, spark, fs)
      case hiveConnection: DqStorageHiveConnection => new DqHiveStorageManager(hiveConnection, spark)
      case jdbcConnection: DqStorageJdbcConnection => new DqJdbcStorageManager(jdbcConnection)
    }
  }
  
  
  sealed trait SparkBasedManager { this: DqStorageManager =>
    protected def getEncoder[R <: Product : TypeTag]: Encoder[R] = Encoders.product[R]
    protected def getSchema(e: Encoder[_]): StructType = StructType(
      e.schema.map(c => StructField(camelToSnakeCase(c.name), c.dataType, c.nullable))
    )
    
    protected def updateData[R <: DQEntity : TypeTag](spark: SparkSession,
                                                      currentData: DataFrame,
                                                      results: Seq[R],
                                                      schema: StructType): DataFrame = {
      val uniqueColumns = results.head.uniqueFieldNames

      val currentDataFmt = currentData.select(
        schema.map(c => col(c.name).cast(c.dataType)) : _*
      ).withColumn("rank", lit(2))

      val newData = spark.createDataFrame(results)
      val newDataFmt = spark.createDataFrame(newData.rdd, schema)
        .withColumn("rank", lit(1))

      require(
        currentDataFmt.schema.zip(newDataFmt.schema)
          .forall(t => (t._1.name, t._1.dataType) == (t._2.name, t._2.dataType)),
        "History storage schema does not match the schema of results being written."
      )

      val w = Window.partitionBy(uniqueColumns.map(col) : _*).orderBy(col("rank"))

      currentDataFmt.union(newDataFmt)
        .withColumn("rn", row_number().over(w))
        .filter(col("rn") === 1)
        .select(schema.map(c => col(c.name)) : _*)
    }

    protected def loadMetricData[R <: MetricResult : TypeTag](currentData: DataFrame,
                                                              encoder: Encoder[R],
                                                              jobId: String,
                                                              metricId: String,
                                                              referenceDate: EnrichedDT,
                                                              window: HistoryWindow): Seq[R] = {
      val metricData = currentData.filter(col("job_id") === jobId).filter(col("metric_id") === metricId)

      val windowData = window match {
        case LastRecords(count, offset) =>
          // a record is one reference date: all results of the same reference date share the rank.
          val w = Window.partitionBy(col("job_id"), col("metric_id")).orderBy(col("reference_date").desc)

          metricData.filter(col("reference_date") < referenceDate.getUtcTS)
            .withColumn("record_number", dense_rank().over(w))
            .filter(col("record_number") <= count + offset && col("record_number") > offset)

        case duration: LastDuration =>
          val (fromDT, untilDT) = getTimeWindow(referenceDate, duration)
          metricData.filter(col("reference_date") >= fromDT).filter(col("reference_date") < untilDT)
      }

      // stored columns are named in snake case while results are read by their field names:
      val resultColumns = encoder.schema.map(c => col(camelToSnakeCase(c.name)).as(c.name))

      windowData.select(resultColumns : _*).as[R](encoder).collect().toSeq
    }
  }
  
  trait SlickProfile { this: DqStorageManager =>
    val dbType: DQStorageType
    
    protected lazy val profile: JdbcProfile = dbType match {
      case DQStorageType.Postgres => PostgresProfile
      case DQStorageType.Oracle => OracleProfile
      case DQStorageType.MySql => MySQLProfile
      case DQStorageType.MSSql => SQLServerProfile
      case DQStorageType.H2 => H2Profile
      case DQStorageType.SQLite => SQLiteProfile
      case _ => PostgresProfile // use postgres profile just in order to get table instances
    }
  }
  
  class DqJdbcStorageManager(val ds: DqStorageJdbcConnection) extends DqStorageManager with SlickProfile {

    val batchSize: Int = 100
    val dbType: DQStorageType = ds.getType
    import profile.api._
    
    implicit val ec: ExecutionContextExecutor = ExecutionContext.fromExecutor(Executors.newWorkStealingPool(4))
    protected val db: profile.backend.DatabaseDef = Database.forDataSource(ds.getDataSource, Some(ds.getMaxConnections))
    val tables: Tables = new Tables(profile)

    private def runUpsert[R <: DQEntity : TypeTag](data: Seq[R],
                                                   ops: tables.DQTableOps[R]): Future[(String, Int)] = {
      val table = ops.getTableQuery(ds.getSchema)
      val tableName = table.baseTableRow.tableName
      
      val conflicts = db.run(
        table.filter { t =>
          data.map(t.getUniqueCond).reduceLeftOption(_ || _).getOrElse(true: Rep[Boolean])
        }.result
      )
      val upsert = conflicts.flatMap{ rows =>
        val predicate = (r: R) => rows.map(rr => rr.uniqueFields).contains(r.uniqueFields)
        val upsertQuery = DBIO.sequence(
          data.filter(predicate).map { nr =>
            table.filter(t => t.getUniqueCond(nr)).update(nr)
          } :+ (table ++= data.filter(!predicate(_)))
        )
        db.run(upsertQuery)
      }

      upsert.map{ s =>
        val numRows = s.map{
          case x: Int => x
          case Some(x) => x.asInstanceOf[Int]
          case None => 0
        }.sum
        (tableName, numRows)
      }
    }

    /**
     * Saves results to a corresponding table in storage database.
     *
     * @param results Sequence of results to be saved
     * @param ops     Implicit table extension methods used to retrieve
     *                instance of Slick table that matches the result type.
     * @tparam R Type of results to be saved
     * @return Results write operation status string.
     * @note Results are saved with use of upsert logic.
     *       Thus, existing records that conflicts with new ones by unique
     *       constraint are found first. Then, these records replaced with new ones
     *       and remaining records are appended to the table.
     *       Process of finding conflicting records involves multiple logical operators
     *       chaining that might lead to stack overflow error in Slick
     *       (see https://github.com/slick/slick/issues/1606).
     *       In order to avoid such error a sequence of results is
     *       split into batches of `batchSize` and upsert operation
     *       is performed per each batch separately.
     */
    protected def saveResults[R <: DQEntity : TypeTag](results: Seq[R])
                                                      (implicit ops: tables.DQTableOps[R]): String =
    if (results.isEmpty) "Nothing to save." else {
      val result = results.grouped(batchSize)
        .map(r => runUpsert[R](r, ops))
        .reduceLeft((fa, fb) => fa.flatMap(a => fb.map(b => (a._1, a._2 + b._2))))

      val (table, numRows) =  Await.result(result, Duration.Inf)
      s"Successfully upsert $numRows rows into table '$table'."
    }

    protected def loadMetricResults[R <: MetricResult : TypeTag](jobId: String,
                                                                 metricId: String,
                                                                 referenceDate: EnrichedDT,
                                                                 window: HistoryWindow)
                                                                (implicit ops: tables.DQTableOps[R]): Seq[R] = {
      val table = ops.getTableQuery(ds.getSchema).asInstanceOf[TableQuery[tables.MetricResultTable[R]]]
      val metricResults = table.filter(t => t.jobId === jobId && t.metricId === metricId)

      val results = window match {
        case LastRecords(count, offset) =>
          // a record is one reference date: first find the dates, then load all results for them.
          val lastDates = metricResults.filter(_.referenceDate < referenceDate.getUtcTS)
            .map(_.referenceDate).distinct.sortBy(_.desc).take(count + offset).result

          db.run(lastDates).map(_.drop(offset)).flatMap { dates =>
            if (dates.isEmpty) Future.successful(Seq.empty[R])
            else db.run(metricResults.filter(t => t.referenceDate >= dates.last && t.referenceDate <= dates.head).result)
          }

        case duration: LastDuration =>
          val (fromDT, untilDT) = getTimeWindow(referenceDate, duration)
          db.run(metricResults.filter(t => t.referenceDate >= fromDT && t.referenceDate < untilDT).result)
      }

      Await.result(results, Duration.Inf)
    }
    
    def close(): Unit = db.close()
    def getConnection: DqStorageConnection = ds
  }
  
  class DqHiveStorageManager(val ds: DqStorageHiveConnection,
                             spark: SparkSession) extends DqStorageManager with SlickProfile with SparkBasedManager {

    private val hiveSchema = ds.getSchema
    val dbType: DQStorageType = ds.getType
    val tables: Tables = new Tables(profile)

    private def getBasicVars[R <: DQEntity : TypeTag](ops: tables.DQTableOps[R]): (String, Encoder[R], StructType) = {
      val tableName = s"$hiveSchema.${ops.getTableName(ops.getTableQuery(None))}"
      val encoder = getEncoder[R]
      val schema = getSchema(encoder)
      (tableName, encoder, schema)
    }
    
    protected def saveResults[R <: DQEntity : TypeTag](results: Seq[R])(implicit ops: tables.DQTableOps[R]): String = {
      val (targetTable, _, schema) = getBasicVars[R](ops)
      if (results.isEmpty) "Nothing to save" else {
        val curJobId = results.head.jobId

        // Hive tables are partitioned by job_id and, therefore, it must be at last position in dataframe:
        val shuffledSchema = StructType(
          schema.filter(_.name != "job_id") ++ schema.filter(_.name == "job_id")
        )

        val currentData = spark.read.table(targetTable).filter(col("job_id") === curJobId)
        val resultsData = updateData(spark, currentData, results, schema)
        resultsData.select(shuffledSchema.map(c => col(c.name)): _*)
          .repartition(1).write.mode(SaveMode.Overwrite).insertInto(targetTable)

        s"Successfully upsert ${results.size} rows into hive table '$targetTable'."
      }
    }

    protected def loadMetricResults[R <: MetricResult : TypeTag](jobId: String,
                                                                 metricId: String,
                                                                 referenceDate: EnrichedDT,
                                                                 window: HistoryWindow)
                                                                (implicit ops: tables.DQTableOps[R]): Seq[R] = {

      val (targetTable, encoder, _) = getBasicVars[R](ops)
      val currentData = Try(spark.read.table(targetTable)).toOption

      currentData.map { df =>
        loadMetricData[R](df, encoder, jobId, metricId, referenceDate, window)
      }.getOrElse(Seq.empty[R])
    }
    
    def close(): Unit = ()
    def getConnection: DqStorageConnection = ds
  }

  class DqFileStorageManager(val ds: DqStorageFileConnection,
                             spark: SparkSession,
                             fs: FileSystem) extends DqStorageManager with SlickProfile with SparkBasedManager {

    private val storagePath = ds.getPath
    val dbType: DQStorageType = ds.getType
    val tables: Tables = new Tables(profile)

    private def getBasicVars
    [R <: DQEntity : TypeTag](ops: tables.DQTableOps[R]): (String, String, Encoder[R], StructType) = {
      val tableName = ops.getTableName(ops.getTableQuery(None))
      val resultsDir = s"$storagePath/$tableName"
      val tmpDir = s"$storagePath/.tmp/$tableName"
      val encoder = getEncoder[R]
      val schema = getSchema(encoder)
      (resultsDir, tmpDir, encoder, schema)
    }

    protected def saveResults[R <: DQEntity : TypeTag](results: Seq[R])(implicit ops: tables.DQTableOps[R]): String = {
      if (results.isEmpty) "Nothing to save" else {
        val (resultsDir, tmpDir, _, schema) = getBasicVars[R](ops)

        val currentData = if (!fs.exists(new Path(resultsDir)))
          spark.createDataFrame(rowRDD = spark.sparkContext.emptyRDD[Row], schema = schema)
        else
          spark.read.parquet(resultsDir).select(schema.map(c => col(c.name).cast(c.dataType)): _*)

        val resultsData = updateData(spark, currentData, results, schema)
        resultsData.write.mode(SaveMode.Overwrite).parquet(tmpDir)
        spark.read.parquet(tmpDir).repartition(1).write.mode(SaveMode.Overwrite).parquet(resultsDir)
        s"Successfully upsert ${results.size} rows into results folder '$resultsDir'."
      }
    }

    protected def loadMetricResults[R <: MetricResult : TypeTag](jobId: String,
                                                                 metricId: String,
                                                                 referenceDate: EnrichedDT,
                                                                 window: HistoryWindow)
                                                                (implicit ops: tables.DQTableOps[R]): Seq[R] = {

      val (resultsDir, _, encoder, _) = getBasicVars[R](ops)
      val currentData = Try(spark.read.parquet(resultsDir)).toOption

      currentData.map { df =>
        loadMetricData[R](df, encoder, jobId, metricId, referenceDate, window)
      }.getOrElse(Seq.empty[R])
    }
    
    def close(): Unit = {
      val tmpDir = new Path(s"$storagePath/.tmp")
      if (fs.exists(tmpDir)) fs.delete(tmpDir, true)
    }
    def getConnection: DqStorageConnection = ds
  }
  
}