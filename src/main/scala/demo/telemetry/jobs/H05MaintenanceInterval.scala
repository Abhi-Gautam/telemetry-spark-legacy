package demo.telemetry.jobs

import demo.telemetry.core.{Common, Consumer, TelemetryJob}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** H05 maintenance interval on the latest maintenance reading per vehicle.
  * Pinned behaviour: km_since_service >= 20000 -> service_due, >= 19000 -> due_soon, else ok.
  * OWNER DECISION (Service policy owner): confirm interval and due-soon margin.
  */
object H05MaintenanceInterval extends TelemetryJob {
  val id = "H05"; val name = "maintenance_interval"; val consumer = Consumer.Service

  def transform(events: DataFrame): DataFrame = {
    val since = col("odometer_km") - col("last_service_km")
    Common.latestBy(Common.dedupe(Common.ofType(events, "maintenance"))
        .filter(col("odometer_km").isNotNull && col("last_service_km").isNotNull), "vehicle_id")
      .select(
        col("vehicle_id"),
        round(since, 1).as("km_since_service"),
        when(since >= 20000.0, "service_due").when(since >= 19000.0, "due_soon").otherwise("ok").as("status")
      )
  }
}
