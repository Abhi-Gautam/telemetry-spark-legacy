package demo.telemetry.jobs

import demo.telemetry.core.{Common, Consumer, TelemetryJob}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** R03 charger type normalization. Raw labels are lower-cased, stripped of non-alphanumerics, then mapped by a closed table. */
object R03ChargerTypeNormalization extends TelemetryJob {
  val id = "R03"; val name = "charger_type_normalization"; val consumer = Consumer.Service

  val table = Seq(
    "dcfast" -> "DCFC", "dcfc" -> "DCFC", "ccs" -> "DCFC", "ccs1" -> "DCFC", "nacs" -> "DCFC", "supercharger" -> "DCFC",
    "l2" -> "L2", "level2" -> "L2", "j1772" -> "L2",
    "l1" -> "L1", "level1" -> "L1", "120v" -> "L1", "walloutlet" -> "L1"
  )

  def transform(events: DataFrame): DataFrame =
    Common.dedupe(Common.ofType(events, "charge_session"))
      .filter(col("phase") === "start" && col("charger_type").isNotNull)
      .withColumn("key", regexp_replace(lower(trim(col("charger_type"))), "[^a-z0-9]", ""))
      .select(
        col("event_id"), col("vehicle_id"), col("session_id"),
        Common.lookup(col("key"), table, "UNKNOWN").as("charger_type"),
        col("charger_type").as("raw_charger_type")
      )
}
