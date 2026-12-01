package demo.telemetry.jobs

import demo.telemetry.core.{Common, Consumer, TelemetryJob}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** H07 coarse region aggregation. Raw coordinates never leave this job.
  * Pinned behaviour: region = floor(lat):floor(lon) (1-degree grid), distinct vehicles per region and UTC day,
  * regions with fewer than 3 vehicles are suppressed.
  * OWNER DECISION (Privacy officer): approve grid size, k=3 suppression and retention of the aggregate.
  */
object H07CoarseRegionAggregation extends TelemetryJob {
  val id = "H07"; val name = "coarse_region_aggregation"; val consumer = Consumer.Service
  val MinVehicles = 3L

  def transform(events: DataFrame): DataFrame =
    Common.dedupe(Common.ofType(events, "location"))
      .filter(col("lat").isNotNull && col("lon").isNotNull)
      .withColumn("region", concat(floor(col("lat")).cast("string"), lit(":"), floor(col("lon")).cast("string")))
      .withColumn("day", substring(col("event_time"), 1, 10))
      .groupBy("region", "day")
      .agg(countDistinct("vehicle_id").as("vehicles"))
      .filter(col("vehicles") >= MinVehicles)
}
