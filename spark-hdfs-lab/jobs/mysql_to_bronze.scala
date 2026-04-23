import org.apache.spark.sql.SparkSession

val jdbcUrl = "jdbc:mysql://mysql:3306/retail_db"

def loadTable(tableName: String): Unit = {
  val df = spark.read
    .format("jdbc")
    .option("url", jdbcUrl)
    .option("driver", "com.mysql.cj.jdbc.Driver")
    .option("dbtable", tableName)
    .option("user", "root")
    .option("password", "root")
    .load()

  df.write
    .mode("overwrite")
    .parquet(s"hdfs://namenode:9000/bronze/mysql/retail_db/$tableName")

  println(s"✓ $tableName loaded")
}

loadTable("categories")
loadTable("customers")
loadTable("departments")
loadTable("orders")
loadTable("order_items")
loadTable("products")

println("DONE")