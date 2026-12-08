package org.checkita.dqf.storage

import org.checkita.dqf.storage.Models._

class InMemoryDqStorageSpec extends DqStorageContract {

  protected def storageName: String = "In-memory DQ Storage"

  protected def withStorage(regular: Seq[ResultMetricRegular], composed: Seq[ResultMetricComposed])
                           (test: DqStorage => Any): Unit = {
    val storage = new InMemoryDqStorage
    regular.foreach(r => storage.put(
      r.jobId, MetricKind.Regular, r.metricId, r.referenceDate, MetricValue(r.metricName, r.result, r.additionalResult)
    ))
    composed.foreach(r => storage.put(
      r.jobId, MetricKind.Composed, r.metricId, r.referenceDate, MetricValue(r.metricName, r.result, r.additionalResult)
    ))
    test(storage)
  }
}
