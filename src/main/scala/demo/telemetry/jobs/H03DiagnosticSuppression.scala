package demo.telemetry.jobs

import demo.telemetry.core.{Common, Consumer, TelemetryJob}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** H03 repeated diagnostic suppression.
  * Pinned behaviour: per vehicle and dtc_code, ordered by event_time then seq, emit an alert for the first event and
  * then only when at least 24 h (86400 s) have passed since the last EMITTED alert.
  * OWNER DECISION (Service engineering owner): when must another alert be raised inside the window?
  */
object H03DiagnosticSuppression extends TelemetryJob {
  val id = "H03"; val name = "diagnostic_suppression"; val consumer = Consumer.Service
  val WindowSeconds = 86400L

  case class Diag(vehicle_id: String, dtc_code: String, event_id: String, event_time: String, ts: Long, seq: Long)
  case class Alert(vehicle_id: String, dtc_code: String, event_id: String, alert_time: String, suppressed_before: Long)

  def transform(events: DataFrame): DataFrame = {
    val spark = events.sparkSession
    import spark.implicits._
    Common.dedupe(Common.ofType(events, "diagnostic"))
      .filter(col("dtc_code").isNotNull)
      .select("vehicle_id", "dtc_code", "event_id", "event_time", "ts", "seq")
      .as[Diag]
      .groupByKey(d => (d.vehicle_id, d.dtc_code))
      .flatMapGroups { (_: (String, String), rows: Iterator[Diag]) =>
        val sorted = rows.map(_.copy()).toArray.sortBy(d => (d.ts, d.seq))
        val alerts = scala.collection.mutable.ArrayBuffer.empty[Alert]
        var lastAlert = Long.MinValue
        var suppressed = 0L
        sorted.foreach { d =>
          if (alerts.isEmpty || d.ts - lastAlert >= WindowSeconds) {
            alerts += Alert(d.vehicle_id, d.dtc_code, d.event_id, d.event_time, suppressed)
            lastAlert = d.ts; suppressed = 0L
          } else suppressed += 1
        }
        alerts.iterator
      }
      .toDF()
  }
}
