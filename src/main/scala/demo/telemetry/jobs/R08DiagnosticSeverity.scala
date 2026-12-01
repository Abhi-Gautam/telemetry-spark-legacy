package demo.telemetry.jobs

import demo.telemetry.core.{Common, Consumer, TelemetryJob}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** R08 catalogued diagnostic severity mapping. Codes outside the catalog are `uncatalogued`. */
object R08DiagnosticSeverity extends TelemetryJob {
  val id = "R08"; val name = "diagnostic_severity"; val consumer = Consumer.Service

  val catalog = Seq("P0A80" -> "critical", "P0AFA" -> "high", "U0100" -> "high", "C0035" -> "medium", "B1000" -> "low")

  def transform(events: DataFrame): DataFrame =
    Common.dedupe(Common.ofType(events, "diagnostic"))
      .filter(col("dtc_code").isNotNull)
      .select(col("event_id"), col("vehicle_id"), col("dtc_code"),
        Common.lookup(col("dtc_code"), catalog, "uncatalogued").as("severity"))
}
