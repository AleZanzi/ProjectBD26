package yelp

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.StructType

object CheckData {
  def main(args: Array[String]): Unit = {
    val base = if (args.nonEmpty) args(0) else "datasets/sample"

    val spark = SparkSession.builder()
      .appName("Yelp CheckData")
      .getOrCreate()

    def read(name: String, schema: StructType) =
      spark.read
        .option("header", "true")
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
        .schema(schema)
        .csv(s"$base/${name}_sample.csv")

    val review   = read("review",   Schemas.review)
    val user     = read("user",     Schemas.user)
    val business = read("business", Schemas.business)

    review.printSchema()
    review.show(5, truncate = false)

    println(s"review:   ${review.count()}")
    println(s"user:     ${user.count()}")
    println(s"business: ${business.count()}")

    val joined = review
      .join(user, "user_id")
      .join(business, "business_id")
    println(s"review dopo join con user e business: ${joined.count()}")

    println(s"review con date null: ${review.filter("date is null").count()}")

    spark.stop()
  }
}