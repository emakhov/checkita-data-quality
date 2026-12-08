package org.checkita.dqf.storage

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import org.checkita.dqf.Common.{fs, settings, spark}
import org.checkita.dqf.storage.HistoryWindow.LastRecords

class NoDqStorageSpec extends AnyWordSpec with Matchers {

  "DQ Storage" must {
    "be the one that does not keep results when storage is not configured" in {
      DqStorage(None) shouldEqual NoDqStorage
    }
  }

  "NoDqStorage" must {
    "not keep results" in {
      NoDqStorage.keepsResults shouldEqual false
    }

    "have no metric history to load" in {
      val history = NoDqStorage.history("some_job", settings.referenceDateTime)
      an[IllegalStateException] should be thrownBy history.load("row_count", MetricKind.Regular, LastRecords(1))
    }

    "have nothing to save, migrate or close" in {
      NoDqStorage.save(null) shouldEqual Seq.empty
      NoDqStorage.migrate() shouldEqual "No migration was run since there is no connection to results storage."
      NoDqStorage.close()
    }
  }
}
