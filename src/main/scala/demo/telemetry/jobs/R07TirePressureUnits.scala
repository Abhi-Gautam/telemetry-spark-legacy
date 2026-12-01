package demo.telemetry.jobs

import demo.telemetry.core.{Common, Consumer, TelemetryJob}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** R07 tire pressure unit conversion to kPa. Units outside kPa/psi/bar (any case) are dropped. */
object R07TirePressureUnits extends TelemetryJob {
  val id = "R07"; val name = "tire_pressure_units"; val consumer = Consumer.Service

  def transform(events: DataFrame): DataFrame = {
    val unit = lower(col("unit"))
    val kpa = when(unit === "kpa", col("value"))
      .when(unit === "psi", col("value") * 6.894757)
      .when(unit === "bar", col("value") * 100.0)
    Common.dedupe(Common.ofType(events, "tire_pressure"))
      .withColumn("kpa", kpa)
      .filter(col("kpa").isNotNull)
      .select(col("event_id"), col("vehicle_id"), col("position"), round(col("kpa"), 1).as("pressure_kpa"))
  }
}
