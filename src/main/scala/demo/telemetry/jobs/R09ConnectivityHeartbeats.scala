package demo.telemetry.jobs

import demo.telemetry.core.{Common, Consumer, TelemetryJob}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** R09 vehicle connectivity heartbeat counts per vehicle and UTC hour. */
object R09ConnectivityHeartbeats extends TelemetryJob {
  val id = "R09"; val name = "connectivity_heartbeats"; val consumer = Consumer.Service

  def transform(events: DataFrame): DataFrame =
    Common.dedupe(Common.ofType(events, "heartbeat"))
      .withColumn("hour", concat(substring(col("event_time"), 1, 13), lit(":00:00Z")))
      .groupBy("vehicle_id", "hour")
      .agg(count(lit(1)).as("heartbeats"))
}
