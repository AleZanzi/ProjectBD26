package yelp

import org.apache.spark.SparkConf
import org.apache.spark.sql.{SaveMode, SparkSession}
import utils._

object YelpApp {

  val path_sample = "/datasets/sample/"
  val path_full   = "/datasets/enriched/"
  val path_output = "/output/"

  def main(args: Array[String]): Unit = {
    if (args.length < 2) {
      println("The first parameter should indicate the job: \"unoptimized\" or \"optimized\"")
      println("The second parameter should indicate the deployment mode (\"local\", \"remote\", or \"sharedRemote\")")
      println("The third (optional) parameter should indicate the dataset: \"sample\" (default) or \"full\"")
      return
    }

    val job = args(0)
    val deploymentMode = args(1)
    val dataset = if (args.length > 2) args(2) else "sample"
    require(job == "unoptimized" || job == "optimized", s"Unknown job: $job")
    require(dataset == "sample" || dataset == "full", s"Unknown dataset: $dataset")

    // Ogni versione imposta la propria configurazione di Spark
    val sparkConf = new SparkConf().setAppName(s"Yelp User & Location - $job - $dataset")
    if (job == "optimized") JobOptimized.configure(sparkConf) else JobUnoptimized.configure(sparkConf)
    val spark = SparkSession.builder.config(sparkConf).getOrCreate()

    Commons.initializeSparkContext(deploymentMode, spark.sparkContext)
    val writeMode = if (deploymentMode == "sharedRemote") "remote" else deploymentMode

    val (dir, suffix) = if (dataset == "full") (path_full, "") else (path_sample, "_sample")
    def datasetPath(name: String): String =
      Commons.getDatasetPath(deploymentMode, dir + name + suffix + ".csv")

    val result =
      if (job == "optimized") JobOptimized.run(spark, datasetPath)
      else JobUnoptimized.run(spark, datasetPath)

    result.explain("formatted")

    // Controlli sul risultato: lanciano job aggiuntivi, quindi per default sono attivi solo in locale
    // e restano spenti nelle esecuzioni su AWS usate per misurare le prestazioni.
    // Si possono forzare con --conf spark.yelp.validate=true|false
    if (sparkConf.getBoolean("spark.yelp.validate", deploymentMode == "local")) {
      Validation.check(spark, result, datasetPath)
    }

    result.
      write.
      mode(SaveMode.Overwrite).
      option("header", "true").
      csv(Commons.getDatasetPath(writeMode, path_output + dataset + "/" + job + "/"))

    spark.stop()
  }
}
