package demo.telemetry.jobs

import demo.telemetry.core.{Common, Consumer, TelemetryJob}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** R02 charge energy by session. Energy events are summed once per event_id. */
object R02ChargeEnergyBySession extends TelemetryJob {
  val id = "R02"; val name = "charge_energy_by_session"; val consumer = Consumer.Service

  def transform(events: DataFrame): DataFrame =
    Common.dedupe(Common.ofType(events, "charge_session"))
      .filter(col("phase") === "energy" && col("energy_wh").isNotNull)
      .groupBy("vehicle_id", "session_id")
      .agg(round(sum("energy_wh"), 3).as("energy_wh"), count(lit(1)).as("energy_events"))
}
