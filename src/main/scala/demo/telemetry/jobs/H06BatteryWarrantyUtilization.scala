package demo.telemetry.jobs

import demo.telemetry.core.{Common, Consumer, TelemetryJob}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** H06 battery warranty utilization on the latest battery_health reading per vehicle.
  * Pinned behaviour: utilization_pct = max(age_days / 365.25 / 8, odometer_km / 160000) * 100, rounded to 1 dp.
  * age_days counts from in_service_date to the event's UTC date. eligible when utilization_pct < 100.
  * OWNER DECISION (Warranty finance owner): confirm which inputs define eligibility.
  */
object H06BatteryWarrantyUtilization extends TelemetryJob {
  val id = "H06"; val name = "battery_warranty_utilization"; val consumer = Consumer.Warranty

  def transform(events: DataFrame): DataFrame = {
    val latest = Common.latestBy(Common.dedupe(Common.ofType(events, "battery_health"))
      .filter(col("in_service_date").isNotNull && col("odometer_km").isNotNull), "vehicle_id")
    val ageDays = datediff(to_date(substring(col("event_time"), 1, 10)), to_date(col("in_service_date")))
    val util = round(greatest(ageDays / 365.25 / 8.0, col("odometer_km") / 160000.0) * 100.0, 1)
    latest.select(col("vehicle_id"), util.as("utilization_pct")).withColumn("eligible", col("utilization_pct") < 100.0)
  }
}
