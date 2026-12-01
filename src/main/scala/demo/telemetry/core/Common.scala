package demo.telemetry.core

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

/** Helpers shared by every job. Behaviour here is part of the pinned reference. */
object Common {
  /** Events of the given types, with `payload.*` flattened and `ts` (epoch seconds) added. */
  def ofType(events: DataFrame, types: String*): DataFrame =
    events
      .filter(col("event_type").isin(types: _*))
      .select(col("event_id"), col("vehicle_id"), col("event_type"), col("event_time"), col("seq"), col("payload.*"))
      .withColumn("ts", unix_timestamp(col("event_time"), "yyyy-MM-dd'T'HH:mm:ss'Z'"))

  /** At-least-once delivery: a redelivered event keeps its event_id. Keep one copy per id. */
  def dedupe(df: DataFrame): DataFrame = {
    val w = Window.partitionBy("event_id").orderBy(col("seq").asc)
    df.withColumn("_rn", row_number().over(w)).filter(col("_rn") === 1).drop("_rn")
  }

  /** Latest row per key, ordered by event_time then producer sequence (arrival order breaks no ties). */
  def latestBy(df: DataFrame, keys: String*): DataFrame = {
    val w = Window.partitionBy(keys.map(col): _*).orderBy(col("ts").desc, col("seq").desc)
    df.withColumn("_rn", row_number().over(w)).filter(col("_rn") === 1).drop("_rn")
  }

  def lookup(c: Column, table: Seq[(String, String)], default: String): Column =
    table.foldLeft(lit(default)) { case (acc, (k, v)) => when(c === k, lit(v)).otherwise(acc) }
}
