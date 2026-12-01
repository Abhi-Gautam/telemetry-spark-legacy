package demo.telemetry.jobs

import demo.telemetry.core.{Common, Consumer, TelemetryJob}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** H01 OTA attempt reconciliation: latest status per vehicle, campaign and attempt.
  * Pinned behaviour: events without attempt_id all fall into one `unattributed` attempt, so a campaign that
  * starts again without an attempt id is NOT split into a new attempt.
  * OWNER DECISION (OTA release owner): should a new `started` without attempt id open a new attempt?
  */
object H01OtaAttemptReconciliation extends TelemetryJob {
  val id = "H01"; val name = "ota_attempt_reconciliation"; val consumer = Consumer.OTA

  def transform(events: DataFrame): DataFrame = {
    val ota = Common.dedupe(Common.ofType(events, "ota_status"))
      .withColumn("attempt_id", coalesce(col("attempt_id"), lit("unattributed")))
    Common.latestBy(ota, "vehicle_id", "campaign_id", "attempt_id")
      .select(col("vehicle_id"), col("campaign_id"), col("attempt_id"), col("status"), col("event_time").as("status_time"))
  }
}
