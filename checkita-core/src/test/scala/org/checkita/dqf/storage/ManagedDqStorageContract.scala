package org.checkita.dqf.storage

import eu.timepit.refined.api.Refined
import org.checkita.dqf.Common.{fs, spark}
import org.checkita.dqf.config.Enums.DQStorageType
import org.checkita.dqf.config.appconf.StorageConfig
import org.checkita.dqf.storage.Connections.DqStorageConnection
import org.checkita.dqf.storage.Managers.DqStorageManager
import org.checkita.dqf.storage.Models._

import java.io.File
import java.nio.file.{Files, Path}

/**
 * Runs DQ Storage contract against storage that is built from storage configuration
 * and keeps its data within temporary directory.
 */
trait ManagedDqStorageContract extends DqStorageContract {

  /** Type of the storage under test. */
  protected def storageType: DQStorageType

  /** Location of the storage within temporary directory. */
  protected def storageUrl(dir: Path): String = dir.toString

  /** Prepares fresh storage for use. */
  protected def prepare(storage: DqStorageManager): Unit = ()

  private def delete(file: File): Unit = {
    Option(file.listFiles()).toSeq.flatten.foreach(delete)
    file.delete()
  }

  protected def withStorage(regular: Seq[ResultMetricRegular], composed: Seq[ResultMetricComposed])
                           (test: DqStorage => Any): Unit = {
    val dir = Files.createTempDirectory("dq-storage-contract")
    val config = StorageConfig(storageType, Refined.unsafeApply(storageUrl(dir)), None, None, None)
    val storage = DqStorageManager(DqStorageConnection(config))
    try {
      prepare(storage)
      import storage.tables.TableImplicits._
      storage.saveResults(regular)
      storage.saveResults(composed)
      test(storage)
    } finally {
      storage.close()
      delete(dir.toFile)
    }
  }
}
