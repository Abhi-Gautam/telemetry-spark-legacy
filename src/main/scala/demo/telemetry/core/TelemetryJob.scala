package demo.telemetry.core

import org.apache.spark.sql.DataFrame

sealed trait Consumer
object Consumer {
  case object OTA extends Consumer
  case object Service extends Consumer
  case object Warranty extends Consumer
}

/** One telemetry job inside the shared Spark application. */
trait TelemetryJob {
  def id: String
  def name: String
  def consumer: Consumer
  def transform(events: DataFrame): DataFrame
}
