package demo.telemetry.core

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

/** Ingestion and sinks shared by all jobs. */
object IO {
  def session(app: String): SparkSession =
    SparkSession.builder()
      .appName(app)
      .master(sys.env.getOrElse("SPARK_MASTER", "local[2]"))
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.ui.enabled", "false")
      .getOrCreate()

  private def parse(raw: DataFrame): DataFrame =
    raw.select(from_json(col("value"), Schema.envelope).as("e")).select("e.*").filter(col("event_id").isNotNull)

  /** JSON-lines file of envelopes (fixtures). */
  def readFile(spark: SparkSession, path: String): DataFrame =
    parse(spark.read.text(path))

  /** Bounded replay of a Kafka topic from earliest to the current end offsets. */
  def readKafka(spark: SparkSession, bootstrap: String, topic: String): DataFrame =
    parse(
      spark.read.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
        .select(col("value").cast("string").as("value"))
    )

  /** Deterministic JSON-lines output: one record per line, sorted. Null fields are omitted. */
  def writeJsonLines(df: DataFrame, path: Path): Long = {
    val lines = df.toJSON.collect().sorted
    Files.createDirectories(path.getParent)
    Files.write(path, (lines.mkString("\n") + (if (lines.nonEmpty) "\n" else "")).getBytes(StandardCharsets.UTF_8))
    lines.length.toLong
  }

  /** Publish one full recompute of a job to `topic`, tagged with source and run id. */
  def writeKafka(df: DataFrame, bootstrap: String, topic: String, jobId: String, source: String, runId: String): Long = {
    val out = df.select(
      lit(jobId).as("key"),
      to_json(struct(lit(jobId).as("job"), lit(source).as("source"), lit(runId).as("run_id"), struct(df.columns.map(col): _*).as("record"))).as("value")
    )
    out.write.format("kafka").option("kafka.bootstrap.servers", bootstrap).option("topic", topic).save()
    out.count()
  }
}
