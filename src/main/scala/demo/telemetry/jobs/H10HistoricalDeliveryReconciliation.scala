package demo.telemetry.jobs

import demo.telemetry.core.{Common, Consumer, TelemetryJob}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** H10 historical delivery reconciliation per order.
  * Pinned behaviour: latest delivered_at by event_time wins; corrections = distinct delivered_at values - 1.
  * A replayed identical delivery is not a correction.
  * OWNER DECISION (Delivery operations owner): may a replay issue corrections downstream?
  */
object H10HistoricalDeliveryReconciliation extends TelemetryJob {
  val id = "H10"; val name = "historical_delivery_reconciliation"; val consumer = Consumer.Warranty

  def transform(events: DataFrame): DataFrame = {
    val d = Common.dedupe(Common.ofType(events, "delivery")).filter(col("order_id").isNotNull && col("delivered_at").isNotNull)
    val latest = Common.latestBy(d, "order_id").select("order_id", "vehicle_id", "delivered_at")
    val corrections = d.groupBy("order_id").agg((countDistinct("delivered_at") - 1).as("corrections"))
    latest.join(corrections, Seq("order_id"))
  }
}
