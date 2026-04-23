from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("WordCount") \
    .master("spark://spark-master:7077") \
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000") \
    .getOrCreate()

sc = spark.sparkContext
sc.setLogLevel("WARN")

lines = sc.textFile("hdfs://namenode:9000/data/sample.txt")
words = lines.flatMap(lambda line: line.split(" "))
counts = words.map(lambda word: (word, 1)).reduceByKey(lambda a, b: a + b)

print("\n========== Word Count Results ==========")
for word, count in counts.collect():
    print(f"  {word}: {count}")
print("=========================================\n")

spark.stop()
