package demo.telemetry.jobs

import demo.telemetry.core.{Common, Consumer, TelemetryJob}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** R04 charge duration: earliest start to latest stop. Sessions missing either side, or ending before they start, are skipped. */
object R04ChargeDuration extends TelemetryJob {
  val id = "R04"; val name = "charge_duration"; val consumer = Consumer.Service

  def transform(events: DataFrame): DataFrame =
    Common.dedupe(Common.ofType(events, "charge_session"))
      .groupBy("vehicle_id", "session_id")
      .agg(
        min(when(col("phase") === "start", col("ts"))).as("start_ts"),
        max(when(col("phase") === "stop", col("ts"))).as("stop_ts")
      )
      .filter(col("start_ts").isNotNull && col("stop_ts").isNotNull && col("stop_ts") >= col("start_ts"))
      .select(col("vehicle_id"), col("session_id"), (col("stop_ts") - col("start_ts")).as("duration_s"))
}
