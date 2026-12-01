package demo.telemetry.jobs

import demo.telemetry.core.{Common, Consumer, TelemetryJob}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

/** R06 trip distance from odometer deltas, ordered by event_time then seq. Negative deltas are ignored. */
object R06TripDistance extends TelemetryJob {
  val id = "R06"; val name = "trip_distance"; val consumer = Consumer.Service

  def transform(events: DataFrame): DataFrame = {
    val w = Window.partitionBy("vehicle_id", "trip_id").orderBy(col("ts"), col("seq"))
    Common.dedupe(Common.ofType(events, "odometer"))
      .filter(col("odometer_km").isNotNull)
      .withColumn("delta", col("odometer_km") - lag("odometer_km", 1).over(w))
      .groupBy("vehicle_id", "trip_id")
      .agg(
        round(coalesce(sum(when(col("delta") > 0, col("delta"))), lit(0.0)), 1).as("distance_km"),
        count(lit(1)).as("readings")
      )
  }
}
