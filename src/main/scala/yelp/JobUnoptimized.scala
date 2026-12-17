package yelp

import org.apache.spark.SparkConf
import org.apache.spark.sql.{SaveMode, SparkSession}
import org.apache.spark.sql.functions._
import utils._

object JobUnoptimized {

  val path_sample = "/datasets/sample/"
  val path_full   = "/datasets/enriched/"
  val path_output = "/output/unoptimized/"

  def main(args: Array[String]): Unit = {
    // Baseline NON ottimizzata: AQE e broadcast automatico disattivati,
    // shuffle partitions al default (200).
    val sparkConf = new SparkConf().
      setAppName("Yelp User & Location - BASE").
      set("spark.sql.adaptive.enabled", "false").
      set("spark.sql.autoBroadcastJoinThreshold", "-1")
    val spark = SparkSession.builder.config(sparkConf).getOrCreate()

    if (args.length < 1) {
      println("The first parameter should indicate the deployment mode (\"local\", \"remote\", or \"sharedRemote\")")
      println("The second (optional) parameter should indicate the dataset: \"sample\" (default) or \"full\"")
      return
    }

    val deploymentMode = args(0)
    val dataset = if (args.length > 1) args(1) else "sample"
    Commons.initializeSparkContext(deploymentMode, spark.sparkContext)
    val writeMode = if (deploymentMode == "sharedRemote") "remote" else deploymentMode

    val (dir, suffix) = if (dataset == "full") (path_full, "") else (path_sample, "_sample")
    def datasetPath(name: String) =
      Commons.getDatasetPath(deploymentMode, dir + name + suffix + ".csv")

    // NON OTTIMIZZATO: schema inferito, tutte le colonne lette
    def read(name: String) =
      spark.read.
        option("header", "true").
        option("escape", "\"").
        option("inferSchema", "true").
        csv(datasetPath(name))

    val reviews = read("review")
    val users   = read("user")
    val businesses = read("business")

    // 1) Numero di recensioni per utente (shuffle su user_id)
    val userActivity = reviews.
      groupBy("user_id").
      agg(count("*").as("user_reviews"))

     // 2) Join con gli utenti e assegnazione della fascia di attività e dello stato elite (almenoo un anno)
    val userBands = userActivity.
      join(users, "user_id").
      withColumn("band",
        when(col("user_reviews") <= 5, "occasional").
        when(col("user_reviews") <= 20, "regular").
        otherwise("power")).
      withColumn("elite_status",
        when(trim(col("elite").cast("string")).isin("", "None") || col("elite").isNull, "non_elite")
          .otherwise("elite"))

    // 3) Ogni recensione con il profilo dell'autore e il luogo dell'attivita'.
    val enriched = reviews.
      join(userBands, "user_id").
      join(businesses, "business_id")

    // 4) Aggregazione finale per area geografica, fascia e stato (shuffle)
    val result = enriched.
      groupBy("state", "city", "band", "elite_status").
      agg(
        count("*").as("num_reviews"),
        round(avg(reviews("stars")), 4).as("avg_stars")
      )

    result.explain("formatted")

    result.write.
      mode(SaveMode.Overwrite).
      option("header", "true").
      csv(Commons.getDatasetPath(writeMode, path_output))

    spark.stop()
  }
}