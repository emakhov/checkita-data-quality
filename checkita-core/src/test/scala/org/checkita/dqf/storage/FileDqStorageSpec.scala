package org.checkita.dqf.storage

import org.checkita.dqf.config.Enums.DQStorageType

class FileDqStorageSpec extends ManagedDqStorageContract {
  protected def storageName: String = "File DQ Storage"
  protected def storageType: DQStorageType = DQStorageType.File
}
