package demo.telemetry.jobs

import demo.telemetry.core.{Common, Consumer, TelemetryJob}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** R05 12 V battery sample rollups per vehicle and UTC day. Samples below 11.8 V count as low. */
object R05Battery12vRollups extends TelemetryJob {
  val id = "R05"; val name = "battery_12v_rollups"; val consumer = Consumer.Service

  def transform(events: DataFrame): DataFrame =
    Common.dedupe(Common.ofType(events, "battery_12v"))
      .filter(col("voltage").isNotNull)
      .withColumn("day", substring(col("event_time"), 1, 10))
      .groupBy("vehicle_id", "day")
      .agg(
        count(lit(1)).as("samples"),
        min("voltage").as("min_v"),
        max("voltage").as("max_v"),
        round(avg("voltage"), 2).as("avg_v"),
        sum(when(col("voltage") < 11.8, 1).otherwise(0)).as("low_samples")
      )
}
