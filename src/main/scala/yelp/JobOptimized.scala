package yelp

import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.StructType

object JobOptimized {

  // Versione OTTIMIZZATA: AQE attivo, broadcast join fino a 50 MB e shuffle partitions configurabili.
  // Le partizioni si scelgono al lancio con --conf spark.yelp.partitions=<n> (default 64),
  // senza ricompilare il jar.
  def configure(conf: SparkConf): Unit = {
    conf.
      set("spark.sql.adaptive.enabled", "true").
      set("spark.sql.autoBroadcastJoinThreshold", (50 * 1024 * 1024).toString).
      set("spark.sql.shuffle.partitions", conf.get("spark.yelp.partitions", "64"))
  }

  def run(spark: SparkSession, datasetPath: String => String): DataFrame = {
    val numPartitions = spark.conf.get("spark.sql.shuffle.partitions").toInt

    // OTTIMIZZAZIONE 1: schema esplicito (evita le letture aggiuntive di inferSchema)
    // enforceSchema=false: verifica che i nomi nell'header corrispondano allo schema
    def read(name: String, schema: StructType) =
      spark.read.
        option("header", "true").
        option("escape", "\"").
        option("enforceSchema", "false").
        schema(schema).
        csv(datasetPath(name))

    // OTTIMIZZAZIONE 2: solo le colonne utili
    val reviews = read("review", Schemas.review).
      select("user_id", "business_id", "stars")

    // Lo stato elite si calcola prima del join: viaggia una stringa corta invece della colonna elite
    val users = read("user", Schemas.user).
      select(col("user_id"), Bands.eliteStatus(col("elite")).as("elite_status"))

    // found = true per ogni attività esistente: dopo il left join distingue le recensioni senza attività
    val businesses = read("business", Schemas.business).
      select(
        col("business_id"),
        trim(col("state")).as("state"),
        trim(col("city")).as("city"),
        lit(true).as("found"))

    // OTTIMIZZAZIONE 3: review viene letta UNA sola volta.
    // 1) Broadcast join con business (nessuno shuffle di business), poi ripartizionamento su user_id
    //    e pre-aggregazione per (utente, luogo). Il left join tiene anche le eventuali recensioni
    //    senza attività: contano per la fascia dell'utente, come nella versione base.
    val userPlaces = reviews.
      join(broadcast(businesses), Seq("business_id"), "left").
      repartition(numPartitions, col("user_id")).
      groupBy("user_id", "state", "city", "found").
      agg(
        count("*").as("n"),
        sum("stars").as("stars_sum"),
        count("stars").as("stars_cnt"))

    // 2) Recensioni totali per utente con una window su user_id: i dati sono già partizionati
    //    per user_id, quindi non serve un altro shuffle. Poi si tengono solo i luoghi esistenti.
    val userBands = userPlaces.
      withColumn("user_reviews", sum("n").over(Window.partitionBy("user_id"))).
      filter(col("found")).
      withColumn("band", Bands.band(col("user_reviews")))

    // 3) Join con gli utenti (shuffle solo di users: l'altro lato è già partizionato su user_id)
    val enriched = userBands.join(users, "user_id")

    // 4) Aggregazione finale. La media è somma / conteggio: le stelle sono valori interi,
    //    quindi le somme sono esatte e il risultato coincide con avg() della versione base
    enriched.
      groupBy("state", "city", "band", "elite_status").
      agg(
        sum("n").as("num_reviews"),
        round(try_divide(sum("stars_sum"), sum("stars_cnt")), 4).as("avg_stars"))
  }
}
