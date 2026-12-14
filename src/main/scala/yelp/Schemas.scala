package yelp

import org.apache.spark.sql.types._

object Schemas {
  val review: StructType = StructType(Seq(
    StructField("review_id",   StringType),
    StructField("user_id",     StringType),
    StructField("business_id", StringType),
    StructField("stars",       DoubleType),
    StructField("date",        TimestampType)
  ))

  val user: StructType = StructType(Seq(
    StructField("user_id",       StringType),
    StructField("review_count",  IntegerType),
    StructField("yelping_since", TimestampType),
    StructField("average_stars", DoubleType),
    StructField("fans",          IntegerType),
    StructField("elite",         StringType)
  ))

  val business: StructType = StructType(Seq(
    StructField("business_id",  StringType),
    StructField("name",         StringType),
    StructField("city",         StringType),
    StructField("state",        StringType),
    StructField("stars",        DoubleType),
    StructField("review_count", IntegerType),
    StructField("is_open",      IntegerType),
    StructField("categories",   StringType)
  ))
}