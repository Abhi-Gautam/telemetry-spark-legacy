package demo.telemetry.jobs

import demo.telemetry.core.{Common, Consumer, TelemetryJob}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** H02 battery health threshold on the latest state-of-health reading per vehicle.
  * Pinned behaviour: warranty_review when soh_pct < 70.0 (strict). 70.0 exactly is not flagged.
  * OWNER DECISION (Warranty policy owner): confirm the warranty cutoff and whether it is inclusive.
  */
object H02BatteryHealthThreshold extends TelemetryJob {
  val id = "H02"; val name = "battery_health_threshold"; val consumer = Consumer.Warranty

  def transform(events: DataFrame): DataFrame =
    Common.latestBy(Common.dedupe(Common.ofType(events, "battery_health")).filter(col("soh_pct").isNotNull), "vehicle_id")
      .select(col("vehicle_id"), col("soh_pct"), col("event_time").as("measured_at"), (col("soh_pct") < 70.0).as("warranty_review"))
}
