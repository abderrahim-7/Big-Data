import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

val spark = SparkSession.builder()
  .appName("Bronze to Silver")
  .getOrCreate()

import spark.implicits._

val bronzePath = "hdfs://namenode:9000/bronze/mysql/retail_db"
val silverPath = "hdfs://namenode:9000/silver/mysql/retail_db"

// LOAD BRONZE DATA
val orders = spark.read.parquet(s"$bronzePath/orders")
val customers = spark.read.parquet(s"$bronzePath/customers")
val orderItems = spark.read.parquet(s"$bronzePath/order_items")
val products = spark.read.parquet(s"$bronzePath/products")
val categories = spark.read.parquet(s"$bronzePath/categories")
val departments = spark.read.parquet(s"$bronzePath/departments")

// CLEANING

val ordersClean = orders
  .dropDuplicates("order_id")
  .na.drop()
  .withColumn("order_date", to_date(col("order_date"), "yyyy-MM-dd HH:mm:ss"))

val customersClean = customers
  .dropDuplicates("customer_id")
  .na.drop()

val orderItemsClean = orderItems
  .dropDuplicates("order_item_id")
  .na.drop()
  .filter(
    col("order_item_quantity") > 0 &&
    col("order_item_subtotal") > 0 &&
    col("order_item_product_price") > 0
  )

val productsClean = products
  .dropDuplicates("product_id")
  .na.drop()

val categoriesClean = categories
  .dropDuplicates("category_id")
  .na.drop()

val departmentsClean = departments
  .dropDuplicates("department_id")
  .na.drop()

println("Data cleaned (duplicates, nulls, dates, invalid values)")

// WRITE CLEAN TABLES (SILVER LAYER)
ordersClean.write.mode("overwrite").parquet(s"$silverPath/orders")
customersClean.write.mode("overwrite").parquet(s"$silverPath/customers")
orderItemsClean.write.mode("overwrite").parquet(s"$silverPath/order_items")
productsClean.write.mode("overwrite").parquet(s"$silverPath/products")
categoriesClean.write.mode("overwrite").parquet(s"$silverPath/categories")
departmentsClean.write.mode("overwrite").parquet(s"$silverPath/departments")

// JOIN TABLES (Question 13)
val finalDF = orderItemsClean
  .join(ordersClean, $"order_item_order_id" === $"order_id")
  .join(customersClean, $"order_customer_id" === $"customer_id")
  .join(productsClean, $"order_item_product_id" === $"product_id")
  .join(categoriesClean, $"product_category_id" === $"category_id")
  .join(departmentsClean, $"category_department_id" === $"department_id")
  .select(
    // KEYS
    $"order_id",
    $"order_date",
    $"customer_id",
    $"product_id",
    $"category_id",
    $"department_id",

    // CUSTOMER INFO
    $"customer_fname",
    $"customer_lname",
    $"customer_city",
    $"customer_state",

    // PRODUCT INFO
    $"product_name",
    $"product_price",

    // CATEGORY / DEPARTMENT
    $"category_name",
    $"department_name",

    // FACT MEASURES
    $"order_item_quantity",
    $"order_item_subtotal",
    $"order_item_product_price"
  )

// PARTITIONING
val finalDFPartitioned = finalDF
  .withColumn("year", year(col("order_date")))
  .withColumn("month", month(col("order_date")))

finalDFPartitioned.write
  .mode("overwrite")
  .partitionBy("year", "month")
  .parquet(s"$silverPath/fact_orders")

println("Final joined dataset created")