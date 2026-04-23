import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

val spark = SparkSession.builder()
  .appName("Silver to Gold")
  .getOrCreate()

val silverPath = "hdfs://namenode:9000/silver/mysql/retail_db"
val goldPath   = "hdfs://namenode:9000/gold/mysql/retail_db"

// Load cleaned dataset
val df = spark.read.parquet(s"$silverPath/fact_orders")

// Create FACT TABLE (sales)
val factSales = df
  .withColumn("year", year(col("order_date")))
  .withColumn("month", month(col("order_date")))
  .select(
    col("order_id"),
    col("order_date"),
    col("year"),
    col("month"),

    col("customer_id"),
    col("product_id"),

    col("order_item_quantity").alias("quantity"),
    col("order_item_product_price").alias("unit_price"),
    col("order_item_subtotal").alias("revenue")
  )

factSales.write
  .mode("overwrite")
  .partitionBy("year", "month")
  .parquet(s"$goldPath/fact_sales")

println("Fact table created")

// Create DIMENSION TABLE (time)
val dimTime = df
  .select(col("order_date"))
  .withColumn("year", year(col("order_date")))
  .withColumn("month", month(col("order_date")))
  .distinct()

dimTime.write
  .mode("overwrite")
  .parquet(s"$goldPath/dim_time")

// Create DIMENSION TABLE (customer)
val dimCustomer = df
  .select(
    col("customer_id"),
    col("customer_fname"),
    col("customer_lname"),
    col("customer_city"),
    col("customer_state")
  )
  .dropDuplicates("customer_id")

dimCustomer.write
  .mode("overwrite")
  .parquet(s"$goldPath/dim_customer")

// Create DIMENSION TABLE (product)
val dimProduct = df
  .select(
    col("product_id"),
    col("product_name"),
    col("product_price")
  )
  .dropDuplicates("product_id")

dimProduct.write
  .mode("overwrite")
  .parquet(s"$goldPath/dim_product")

// Create DIMENSION TABLE (category)
val dimCategory = df
  .select(
    col("category_id"),
    col("category_name")
  )

dimCategory.write
  .mode("overwrite")
    .parquet(s"$goldPath/dim_category")

// Create DIMENSION TABLE (department)
val dimDepartment = df
  .select(
    col("department_id"),
    col("department_name")
  )

dimDepartment.write
  .mode("overwrite")
  .parquet(s"$goldPath/dim_department")


println("Dimension tables created")

