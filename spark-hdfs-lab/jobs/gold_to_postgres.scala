import org.apache.spark.sql.SparkSession

val spark = SparkSession.builder()
  .appName("Gold to PostgreSQL")
  .getOrCreate()

val goldPath = "hdfs://namenode:9000/gold/mysql/retail_db"
val jdbcUrl  = "jdbc:postgresql://postgres:5432/retail_gold"
val jdbcProps = new java.util.Properties()
jdbcProps.setProperty("user", "admin")
jdbcProps.setProperty("password", "admin")
jdbcProps.setProperty("driver", "org.postgresql.Driver")

def writeToPostgres(df: org.apache.spark.sql.DataFrame, table: String): Unit = {
  df.write
    .mode("overwrite")
    .jdbc(jdbcUrl, table, jdbcProps)
  println(s"Written: $table")
}

writeToPostgres(spark.read.parquet(s"$goldPath/fact_sales"),     "gold_fact_sales")
writeToPostgres(spark.read.parquet(s"$goldPath/dim_customer"),   "gold_dim_customer")
writeToPostgres(spark.read.parquet(s"$goldPath/dim_product"),    "gold_dim_product")
writeToPostgres(spark.read.parquet(s"$goldPath/dim_category"),   "gold_dim_category")
writeToPostgres(spark.read.parquet(s"$goldPath/dim_department"), "gold_dim_department")
writeToPostgres(spark.read.parquet(s"$goldPath/dim_time"),       "gold_dim_time")

println("All gold tables loaded into PostgreSQL!")