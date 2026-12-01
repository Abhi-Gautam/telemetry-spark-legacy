package demo.telemetry.jobs

import demo.telemetry.core.{Common, Consumer, TelemetryJob}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** R01 OTA failure reasons by known code. Codes outside the closed catalog become `unknown`. */
object R01OtaFailureReasons extends TelemetryJob {
  val id = "R01"; val name = "ota_failure_reasons"; val consumer = Consumer.OTA

  val catalog = Seq(
    "E100" -> "download_timeout",
    "E200" -> "insufficient_battery",
    "E300" -> "checksum_mismatch",
    "E400" -> "install_rollback"
  )

  def transform(events: DataFrame): DataFrame =
    Common.dedupe(Common.ofType(events, "ota_status"))
      .filter(col("status") === "failed")
      .withColumn("reason", Common.lookup(col("failure_code"), catalog, "unknown"))
      .groupBy("campaign_id", "reason")
      .agg(count(lit(1)).as("failures"))
}
