package org.checkita.dqf.storage

import java.sql.Timestamp

/**
 * Metric history of the `earthquakes_base_job`: daily results of several metrics for September 2023.
 * Reference dates are the start of each day in GMT+3: the time zone of the test application settings.
 */
object EarthquakesMetricHistory {

  val jobId: String = "earthquakes_base_job"

  private val firstReferenceDate: Long = 1693504800000L // 2023-09-01 in GMT+3
  private val day: Long = 86400000L

  private val quantile99th: Seq[Double] = Seq(
    4.9, 4.8, 4.886000000000002, 4.875333333333333, 5.0,
    4.888285714285714, 4.8, 5.5, 4.996999999999997, 4.9,
    5.1, 5.092500000000001, 5.072999999999999, 5.1, 5.0,
    4.9830000000000005, 5.0813333333333315, 5.0, 4.9, 5.2,
    5.543999999999994, 5.0, 4.7, 4.7700000000000005, 4.7,
    5.2, 5.0, 5.600000000000006, 5.191999999999999, 4.9
  )

  private val avgMagError: Seq[Double] = Seq(
    0.17618881098227518, 0.2654628175328045, 0.2052366402044131, 0.19648030294150914, 0.2139131481594753,
    0.2889147335302483, 0.2495403023422281, 0.20791222423818237, 0.2465330941063948, 0.2349013271098659,
    0.26123322469264587, 0.1975045704143367, 0.22844007605740715, 0.203637860954501, 0.2022455800862394,
    0.2627375071058393, 0.1962248865095508, 0.22026651062781025, 0.1870242056862292, 0.20919306767715712,
    0.21764759684363952, 0.23720699909345924, 0.2068237304904052, 0.2272816088270189, 0.21221957050953352,
    0.19586835293399465, 0.19762746443696375, 0.19921230639064577, 0.22229501517922212, 0.2694984322326284
  )

  private val magMedToAvgDvg: Seq[Double] = Seq(
    0.9024658121748751, 0.9090392589608467, 0.8435184058649583, 0.854589648337829, 0.8469668452294773,
    0.8935975710170357, 0.9267248691588087, 0.8693833713338106, 0.87834251228419, 0.9162668321426906,
    0.8975448814233661, 0.8583749529287575, 0.8740387915387454, 0.8596782092818662, 0.8165634387035722,
    0.8129890282995168, 0.8383557376709281, 0.7913379180754995, 0.8791275254422154, 0.8319767353757359,
    0.8067184795960717, 0.8068281551127384, 0.857218240503336, 0.832168175301016, 0.8494377872064569,
    0.8358604408450994, 0.8563806622540239, 0.8498774649481479, 0.8654328079267528, 0.8069703528704957
  )

  private def put(storage: InMemoryDqStorage,
                  kind: MetricKind,
                  metricId: String,
                  metricName: String,
                  results: Seq[Double]): Unit =
    results.zipWithIndex.foreach { case (result, idx) => storage.put(
      jobId, kind, metricId, new Timestamp(firstReferenceDate + idx * day), MetricValue(metricName, result, None)
    )}

  /** DQ Storage that holds the history. */
  val storage: InMemoryDqStorage = {
    val s = new InMemoryDqStorage
    put(s, MetricKind.Regular, "99th_quantile", "GET_QUANTILE", quantile99th)
    put(s, MetricKind.Regular, "avg_mag_error", "AVG_NUMBER", avgMagError)
    put(s, MetricKind.Composed, "mag_med_to_avg_dvg", "COMPOSED", magMedToAvgDvg)
    s
  }
}
