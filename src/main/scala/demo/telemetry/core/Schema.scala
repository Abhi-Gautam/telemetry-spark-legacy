package demo.telemetry.core

import org.apache.spark.sql.types._

/** Shared envelope for every vehicle-to-cloud event on `telemetry.raw.v1`. */
object Schema {
  val payload: StructType = StructType(Seq(
    StructField("campaign_id", StringType),
    StructField("attempt_id", StringType),
    StructField("status", StringType),
    StructField("failure_code", StringType),
    StructField("session_id", StringType),
    StructField("phase", StringType),
    StructField("energy_wh", DoubleType),
    StructField("charger_type", StringType),
    StructField("ambient_temp_c", DoubleType),
    StructField("voltage", DoubleType),
    StructField("trip_id", StringType),
    StructField("odometer_km", DoubleType),
    StructField("position", StringType),
    StructField("value", DoubleType),
    StructField("unit", StringType),
    StructField("dtc_code", StringType),
    StructField("dtc", StringType),
    StructField("sev", IntegerType),
    StructField("severity", StringType),
    StructField("payload_version", StringType),
    StructField("version", StringType),
    StructField("soh_pct", DoubleType),
    StructField("in_service_date", StringType),
    StructField("last_service_km", DoubleType),
    StructField("lat", DoubleType),
    StructField("lon", DoubleType),
    StructField("cohort", StringType),
    StructField("order_id", StringType),
    StructField("delivered_at", StringType)
  ))

  val envelope: StructType = StructType(Seq(
    StructField("event_id", StringType, nullable = false),
    StructField("vehicle_id", StringType, nullable = false),
    StructField("event_type", StringType, nullable = false),
    StructField("event_time", StringType, nullable = false),
    StructField("seq", LongType, nullable = false),
    StructField("payload", payload)
  ))
}
