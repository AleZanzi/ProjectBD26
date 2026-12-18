package yelp

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

// Controlli di correttezza sul risultato, uguali per le due versioni
object Validation {

  def check(spark: SparkSession, result: DataFrame, datasetPath: String => String): Unit = {
    def read(name: String) =
      spark.read.option("header", "true").option("escape", "\"").csv(datasetPath(name))

    val reviews = read("review").select("user_id", "business_id")
    val users = read("user").select("user_id")
    val businesses = read("business").select("business_id")

    // 1) Le chiavi del risultato sono uniche
    val duplicateKeys = result.
      groupBy("state", "city", "band", "elite_status").count().
      filter(col("count") > 1).count()

    // 2) Nessuna recensione persa o duplicata: il totale coincide con le recensioni
    //    che trovano sia l'utente sia l'attività
    val expectedReviews = reviews.join(users, "user_id").join(businesses, "business_id").count()
    val totalReviews = result.agg(sum("num_reviews")).first().getLong(0)

    // 3) Gli identificativi di utenti e attività sono unici (ipotesi su cui si basano i join)
    val duplicateUsers = users.count() - users.distinct().count()
    val duplicateBusinesses = businesses.count() - businesses.distinct().count()

    // 4) Le medie sono valori di stelle validi
    val invalidAvg = result.filter(col("avg_stars").isNull || col("avg_stars") < 1 || col("avg_stars") > 5).count()

    println("\n--- VALIDATION ---")
    println(s"Result rows:          ${result.count()}")
    println(s"Duplicate keys:       $duplicateKeys")
    println(s"Reviews in result:    $totalReviews")
    println(s"Reviews expected:     $expectedReviews")
    println(s"Duplicate user_id:    $duplicateUsers")
    println(s"Duplicate business_id: $duplicateBusinesses")
    println(s"Invalid avg_stars:    $invalidAvg")

    require(duplicateKeys == 0, "Duplicate keys in the result")
    require(totalReviews == expectedReviews, "Reviews lost or duplicated")
    require(duplicateUsers == 0 && duplicateBusinesses == 0, "Duplicate identifiers")
    require(invalidAvg == 0, "Invalid avg_stars")
    println("Validation passed.\n")
  }
}
