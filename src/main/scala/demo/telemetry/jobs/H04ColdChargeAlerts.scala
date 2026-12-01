package demo.telemetry.jobs

import demo.telemetry.core.{Common, Consumer, TelemetryJob}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** H04 cold-charge alerts on charge session start.
  * Pinned behaviour: alert when ambient_temp_c <= -10.0 (inclusive), for any charger type.
  * OWNER DECISION (Customer experience owner): approve the customer-facing threshold.
  */
object H04ColdChargeAlerts extends TelemetryJob {
  val id = "H04"; val name = "cold_charge_alerts"; val consumer = Consumer.Service

  def transform(events: DataFrame): DataFrame =
    Common.dedupe(Common.ofType(events, "charge_session"))
      .filter(col("phase") === "start" && col("ambient_temp_c").isNotNull && col("ambient_temp_c") <= -10.0)
      .select("event_id", "vehicle_id", "session_id", "ambient_temp_c")
}
