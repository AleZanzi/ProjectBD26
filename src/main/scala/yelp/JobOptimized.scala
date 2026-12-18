package yelp

import org.apache.spark.SparkConf
import org.apache.spark.sql.{SaveMode, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.StructType
import utils._

object JobOptimized {

  val path_sample = "/datasets/sample/"
  val path_full   = "/datasets/enriched/"
  val path_output = "/output/optimized/"

  // Valore iniziale per il sample: da ricalibrare sul dataset completo e sul cluster
  val shuffle_partitions = 64

  def main(args: Array[String]): Unit = {
    // Versione OTTIMIZZATA: AQE attivo, broadcast join (50MB) e shuffle partitions configurate
    val sparkConf = new SparkConf().
      setAppName("Yelp User & Location - OPT").
      set("spark.sql.adaptive.enabled", "true").
      set("spark.sql.autoBroadcastJoinThreshold", (50 * 1024 * 1024).toString).
      set("spark.sql.shuffle.partitions", shuffle_partitions.toString)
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

    // OTTIMIZZAZIONE 1: schema esplicito (evita la lettura aggiuntiva per inferSchema)
    // enforceSchema=false: verifica che i nomi nell'header corrispondano allo schema
    def read(name: String, schema: StructType) =
      spark.read.
        option("header", "true").
        option("escape", "\"").
        option("enforceSchema", "false").
        schema(schema).
        csv(datasetPath(name))

    // OTTIMIZZAZIONE 2: Column Pruning anticipato (selezioniamo solo le colonne utili)
    val reviews = read("review", Schemas.review).
      select("user_id", "business_id", "stars")

    val users = read("user", Schemas.user).
      select("user_id", "elite")

    val businesses = read("business", Schemas.business).
      select("business_id", "state", "city")

    // OTTIMIZZAZIONE 3: Caching di reviews perché viene usata due volte (Step 1 e Step 3)
    //La cache di reviews è stata provata e scartata:
    //i dati non stanno in memoria e il costo di materializzazione supera il beneficio
    //reviews.cache()

    // 1) Aggregazione per utente (shuffle su user_id)
    val userActivity = reviews.
      groupBy("user_id").
      agg(count("*").as("user_reviews"))

    // 2) Join con users e assegnazione fascia di attività e stato elite (shuffle su user_id)
    val userBands = userActivity.
      join(users, "user_id").
      withColumn("band",
        when(col("user_reviews") <= 5, "occasional").
          when(col("user_reviews") <= 20, "regular").
          otherwise("power")).
      withColumn("elite_status",
        when(trim(col("elite")).isin("", "None") || col("elite").isNull, "non_elite").
          otherwise("elite")).
      select("user_id", "band", "elite_status")

    // 3) Join con reviews e Broadcast Hash Join su businesses (evita lo shuffle della tabella business)
    val enriched = reviews.
      join(userBands, "user_id").
      join(broadcast(businesses), "business_id")

    // 4) Aggregazione finale per area geografica e fascia
    val result = enriched.
      groupBy("state", "city", "band", "elite_status").
      agg(
        count("*").as("num_reviews"),
        round(avg("stars"), 4).as("avg_stars")
      )

    result.explain("formatted")

    result.
      write.
      mode(SaveMode.Overwrite).
      option("header", "true").
      csv(Commons.getDatasetPath(writeMode, path_output))

    //reviews.unpersist()
    spark.stop()
  }
}
