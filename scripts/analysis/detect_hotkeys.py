# scripts/12_detect_hotkeys.py
from collections import Counter
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
import sys

def topk_global(df, key_col='mes', k=10):
    return df.groupBy(key_col).count().orderBy('count', ascending=False).limit(k)

def topk_per_partition(df, key_col='mes', k=5):
    rdd = df.select(key_col).rdd.map(lambda r: (r[0], 1))
    # mapPartitions to get local counts per partition
    def part_counts(it):
        c = Counter()
        for kx, v in it:
            c[kx] += v
        for key, cnt in c.items():
            yield (key, cnt)
    local = rdd.mapPartitions(part_counts).reduceByKey(lambda a,b: a+b)
    return local.takeOrdered(k, key=lambda x: -x[1])

if __name__ == "__main__":
    path = sys.argv[1] if len(sys.argv) > 1 else "data/vendas_medium.csv"
    k = int(sys.argv[2]) if len(sys.argv) > 2 else 10

    spark = SparkSession.builder.master("local[*]").appName("detect_hotkeys").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    df = spark.read.csv(path, header=True, inferSchema=True)
    print("Top K global:")
    topk_global(df, 'mes', k).show(truncate=False)

    print("Top K aggregated from partitions (sample):")
    for key, cnt in topk_per_partition(df, 'mes', k):
        print(f"{key}: {cnt}")

    spark.stop()
