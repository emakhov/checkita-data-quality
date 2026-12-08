package org.checkita.dqf.storage

import eu.timepit.refined.api.Refined
import org.checkita.dqf.Common.{fs, spark}
import org.checkita.dqf.config.Enums.DQStorageType
import org.checkita.dqf.config.appconf.StorageConfig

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

  private def delete(file: File): Unit = {
    Option(file.listFiles()).toSeq.flatten.foreach(delete)
    file.delete()
  }

  protected def withStorage(saveErrors: Boolean)(test: DqStorage => Any): Unit = {
    val dir = Files.createTempDirectory("dq-storage-contract")
    val config = StorageConfig(storageType, Refined.unsafeApply(storageUrl(dir)), None, None, None, saveErrors)
    val storage = DqStorage(Some(config))
    try {
      if (supportsMigration) storage.migrate()
      test(storage)
    } finally {
      storage.close()
      delete(dir.toFile)
    }
  }
}
