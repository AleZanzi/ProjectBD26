package yelp

import org.apache.spark.sql.Column
import org.apache.spark.sql.functions._

// Regole di classificazione degli utenti, condivise dalle due versioni del job
// (così sono identiche per costruzione)
object Bands {

  // Fascia di attività in base al numero di recensioni scritte
  def band(userReviews: Column): Column =
    when(userReviews <= 5, "occasional").
      when(userReviews <= 20, "regular").
      otherwise("power")

  // Elite se la colonna elite contiene almeno un anno
  def eliteStatus(elite: Column): Column =
    when(elite.isNull || trim(elite.cast("string")).isin("", "None"), "non_elite").
      otherwise("elite")
}
