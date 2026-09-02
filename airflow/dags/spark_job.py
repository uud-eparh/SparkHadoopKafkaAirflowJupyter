from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, sum as spark_sum

def main():
    # Создаём Spark сессию с HDFS
    spark = SparkSession.builder \
        .appName("Airflow_ETL_Test") \
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020") \
        .getOrCreate()
    
    try:
        print("🔍 Reading data from HDFS...")
        
        # Читаем CSV из HDFS
        df = spark.read.option("header", "true").csv("hdfs://namenode:8020/spark_input/test_data.csv")
        
        print(f"📊 Loaded {df.count()} rows")
        df.printSchema()
        df.show(5)
        
        # Вычисляем агрегаты
        result = df.groupBy("category").agg(
            count("id").alias("count"),
            avg("value").alias("avg_value"),
            spark_sum("value").alias("sum_value")
        )
        
        print("📈 Aggregated results:")
        result.show()
        
        # Сохраняем результат в HDFS
        result.write.mode("overwrite").parquet("hdfs://namenode:8020/spark_output/result.parquet")
        print("✅ Results saved to HDFS")
        
        print(f"✅ Processed {df.count()} rows across {result.count()} categories")
        
    except Exception as e:
        print(f"❌ Error: {e}")
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
