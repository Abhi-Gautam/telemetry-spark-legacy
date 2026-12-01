package demo.telemetry.jobs

import demo.telemetry.core.{Common, Consumer, TelemetryJob}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** M01 OTA campaign status per vehicle and campaign.
  * Latest event_time wins, so an older `started` that arrives after `succeeded` does not regress the status.
  * A redelivered completion (same event_id) counts once.
  */
object M01OtaCampaignStatus extends TelemetryJob {
  val id = "M01"; val name = "ota_campaign_status"; val consumer = Consumer.OTA

  def transform(events: DataFrame): DataFrame = {
    val ota = Common.dedupe(Common.ofType(events, "ota_status"))
    val latest = Common.latestBy(ota, "vehicle_id", "campaign_id")
      .select(col("vehicle_id"), col("campaign_id"), col("status"), col("event_time").as("status_time"))
    val completions = ota.groupBy("vehicle_id", "campaign_id")
      .agg(countDistinct(when(col("status") === "succeeded", col("event_id"))).as("completions"))
    latest.join(completions, Seq("vehicle_id", "campaign_id"))
      .select("vehicle_id", "campaign_id", "status", "status_time", "completions")
  }
}
