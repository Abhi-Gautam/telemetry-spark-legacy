package demo.telemetry.jobs

import demo.telemetry.core.{Common, Consumer, TelemetryJob}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** H09 diagnostic payload version translation to the v2 shape.
  * Pinned behaviour: v1 uses dtc_code and integer sev (1 low, 2 medium, 3 high, 4 critical, other -> unknown).
  * v2 uses dtc (falling back to dtc_code) and severity (missing -> unspecified). Other versions are dropped.
  * OWNER DECISION (Diagnostics platform owner): confirm downstream compatibility for unknown severities and versions.
  */
object H09DiagnosticPayloadTranslation extends TelemetryJob {
  val id = "H09"; val name = "diagnostic_payload_translation"; val consumer = Consumer.Service

  def transform(events: DataFrame): DataFrame = {
    val d = Common.dedupe(Common.ofType(events, "diagnostic"))
    val v1Severity = when(col("sev") === 1, "low").when(col("sev") === 2, "medium")
      .when(col("sev") === 3, "high").when(col("sev") === 4, "critical").otherwise("unknown")
    val v1 = d.filter(col("payload_version") === "v1")
      .select(col("event_id"), col("vehicle_id"), col("dtc_code").as("dtc"), v1Severity.as("severity"), lit("v1").as("source_version"))
    val v2 = d.filter(col("payload_version") === "v2")
      .select(col("event_id"), col("vehicle_id"), coalesce(col("dtc"), col("dtc_code")).as("dtc"),
        coalesce(col("severity"), lit("unspecified")).as("severity"), lit("v2").as("source_version"))
    v1.unionByName(v2)
  }
}
