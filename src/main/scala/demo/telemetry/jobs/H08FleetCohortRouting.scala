package demo.telemetry.jobs

import demo.telemetry.core.{Common, Consumer, TelemetryJob}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** H08 fleet cohort routing for every vehicle that reports a software version.
  * Pinned behaviour: latest cohort per vehicle; employee -> ring0, beta -> ring1, anything else or none -> ring2.
  * OWNER DECISION (Release management owner): name the required release owner per ring.
  */
object H08FleetCohortRouting extends TelemetryJob {
  val id = "H08"; val name = "fleet_cohort_routing"; val consumer = Consumer.OTA

  def transform(events: DataFrame): DataFrame = {
    val vehicles = Common.dedupe(Common.ofType(events, "software_version")).select("vehicle_id").distinct()
    val cohorts = Common.latestBy(Common.dedupe(Common.ofType(events, "cohort")).filter(col("cohort").isNotNull), "vehicle_id")
      .select("vehicle_id", "cohort")
    vehicles.join(cohorts, Seq("vehicle_id"), "left")
      .withColumn("ring", when(col("cohort") === "employee", "ring0").when(col("cohort") === "beta", "ring1").otherwise("ring2"))
      .select("vehicle_id", "cohort", "ring")
  }
}
