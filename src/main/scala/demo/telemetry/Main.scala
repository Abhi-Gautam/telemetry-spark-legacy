package demo.telemetry

import java.nio.file.Paths
import java.util.UUID

import demo.telemetry.core.IO

/** Single Spark application that hosts all telemetry jobs.
  *
  *   reference --fixtures fixtures --out expected          run every job on its own fixture and on the full stream
  *   run --job M01 --file fixtures/all-events.jsonl --out out/M01.jsonl
  *   kafka-run --bootstrap localhost:9092 --topic telemetry.raw.v1 --jobs M01,R02 --out-prefix spark.out.
  *   kafka-run ... --out-dir out/                          bounded replay to files instead of topics
  *   serve --bootstrap ... --topic ... --jobs ... --out-prefix spark.out. --interval-s 15   repeat kafka-run
  */
object Main {
  def main(args: Array[String]): Unit = {
    val opts = args.drop(1).grouped(2).collect { case Array(k, v) => k.stripPrefix("--") -> v }.toMap
    val spark = IO.session("telemetry-spark-legacy")
    spark.sparkContext.setLogLevel("WARN")
    args.headOption match {
      case Some("reference") =>
        val fixtures = opts.getOrElse("fixtures", "fixtures"); val out = opts.getOrElse("out", "expected")
        val all = IO.readFile(spark, s"$fixtures/all-events.jsonl").cache()
        Registry.jobs.foreach { job =>
          val full = IO.writeJsonLines(job.transform(all), Paths.get(out, s"${job.id}.jsonl"))
          val own = IO.writeJsonLines(job.transform(IO.readFile(spark, s"$fixtures/${job.id}.jsonl")), Paths.get(out, "cases", s"${job.id}.jsonl"))
          println(f"${job.id}%-4s ${job.name}%-36s full=$full%3d cases=$own%3d")
        }
      case Some("run") =>
        val job = Registry.byId(opts("job"))
        val n = IO.writeJsonLines(job.transform(IO.readFile(spark, opts("file"))), Paths.get(opts("out")))
        println(s"${job.id} wrote $n records")
      case Some("kafka-run") => kafkaRun(spark, opts)
      case Some("serve") =>
        val interval = opts.getOrElse("interval-s", "15").toLong
        while (true) { kafkaRun(spark, opts); Thread.sleep(interval * 1000) }
      case other => sys.error(s"unknown command $other")
    }
    spark.stop()
  }

  private def kafkaRun(spark: org.apache.spark.sql.SparkSession, opts: Map[String, String]): Unit = {
    val events = IO.readKafka(spark, opts("bootstrap"), opts.getOrElse("topic", "telemetry.raw.v1")).cache()
    val runId = opts.getOrElse("run-id", UUID.randomUUID().toString.take(8))
    val ids = opts.get("jobs").map(_.split(",").toSeq).getOrElse(Registry.jobs.map(_.id))
    ids.map(Registry.byId).foreach { job =>
      val df = job.transform(events)
      opts.get("out-dir") match {
        case Some(dir) => println(s"${job.id} run=$runId records=${IO.writeJsonLines(df, Paths.get(dir, s"${job.id}.jsonl"))}")
        case None =>
          val topic = opts.getOrElse("out-prefix", "spark.out.") + job.id.toLowerCase
          println(s"${job.id} run=$runId topic=$topic records=${IO.writeKafka(df, opts("bootstrap"), topic, job.id, "spark", runId)}")
      }
    }
    events.unpersist()
  }
}
