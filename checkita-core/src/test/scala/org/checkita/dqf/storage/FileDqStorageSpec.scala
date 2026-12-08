package org.checkita.dqf.storage

import org.checkita.dqf.config.Enums.DQStorageType

import java.io.File
import java.nio.file.Path

class FileDqStorageSpec extends ManagedDqStorageContract {
  protected def storageName: String = "File DQ Storage"
  protected def storageType: DQStorageType = DQStorageType.File

  override protected def supportsMigration: Boolean = false

  private var storageDir: Option[Path] = None

  override protected def storageUrl(dir: Path): String = {
    storageDir = Some(dir)
    super.storageUrl(dir)
  }

  storageName must {
    "remove temporary files when it is closed" in {
      var tmpDir: Option[File] = None

      withStorage() { storage =>
        storage.save(resultSet(Seq(regular("row_count", 1, 101))))
        tmpDir = storageDir.map(_.resolve(".tmp").toFile)
        tmpDir.map(_.exists) shouldEqual Some(true)
        storage.close()
        tmpDir.map(_.exists) shouldEqual Some(false)
      }
    }
  }
}
