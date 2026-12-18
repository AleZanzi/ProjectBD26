package yelp

import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object JobUnoptimized {

  // Baseline NON ottimizzata: AQE e broadcast automatico disattivati,
  // shuffle partitions al default (200). Così il piano è quello "statico" scelto da Spark
  // e si misura l'effetto delle scelte fatte nella versione ottimizzata.
  def configure(conf: SparkConf): Unit = {
    conf.
      set("spark.sql.adaptive.enabled", "false").
      set("spark.sql.autoBroadcastJoinThreshold", "-1")
  }

  def run(spark: SparkSession, datasetPath: String => String): DataFrame = {

    // NON OTTIMIZZATO: schema inferito, tutte le colonne lette
    def read(name: String) =
      spark.read.
        option("header", "true").
        option("escape", "\"").
        option("inferSchema", "true").
        csv(datasetPath(name))

    val reviews = read("review")
    val users   = read("user")
    val businesses = read("business").
      withColumn("state", trim(col("state"))).
      withColumn("city", trim(col("city")))

    // 1) Numero di recensioni per utente (shuffle su user_id)
    val userActivity = reviews.
      groupBy("user_id").
      agg(count("*").as("user_reviews"))

    // 2) Join con gli utenti e assegnazione della fascia di attività e dello stato elite
    val userBands = userActivity.
      join(users, "user_id").
      withColumn("band", Bands.band(col("user_reviews"))).
      withColumn("elite_status", Bands.eliteStatus(col("elite")))

    // 3) Ogni recensione con il profilo dell'autore e il luogo dell'attività
    val enriched = reviews.
      join(userBands, "user_id").
      join(businesses, "business_id")

    // 4) Aggregazione finale per area geografica, fascia e stato elite (shuffle)
    enriched.
      groupBy("state", "city", "band", "elite_status").
      agg(
        count("*").as("num_reviews"),
        round(avg(reviews("stars")), 4).as("avg_stars"))
  }
}
