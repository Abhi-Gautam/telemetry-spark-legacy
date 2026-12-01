package demo.telemetry.jobs

import demo.telemetry.core.{Common, Consumer, TelemetryJob}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** R10 fleet software version inventory: vehicles per currently reported version. */
object R10SoftwareVersionInventory extends TelemetryJob {
  val id = "R10"; val name = "software_version_inventory"; val consumer = Consumer.OTA

  def transform(events: DataFrame): DataFrame =
    Common.latestBy(Common.dedupe(Common.ofType(events, "software_version")).filter(col("version").isNotNull), "vehicle_id")
      .groupBy("version")
      .agg(count(lit(1)).as("vehicles"))
}
