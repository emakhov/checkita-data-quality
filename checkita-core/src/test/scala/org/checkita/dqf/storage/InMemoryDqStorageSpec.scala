package org.checkita.dqf.storage

class InMemoryDqStorageSpec extends DqStorageContract {

  protected def storageName: String = "In-memory DQ Storage"

  protected def withStorage(saveErrors: Boolean)(test: DqStorage => Any): Unit =
    test(new InMemoryDqStorage(saveErrors))
}
