# scripts/15_partial_agg_wrapper.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
def df_groupby_count(df, key_col):
    return df.groupBy(key_col).count()

def rdd_reducebykey_count(df, key_col):
    rdd = df.select(key_col).rdd.map(lambda r: (r[0], 1))
    return rdd.reduceByKey(lambda a,b: a+b).collect()

def map_partitions_partial(df, key_col):
    def part_counts(it):
        from collections import Counter
        c = Counter()
        for row in it:
            c[row[key_col]] += 1
        for k,v in c.items():
            yield (k, v)
    rdd = df.rdd.map(lambda r: {key_col: r[key_col]})
    # rdd of dicts; adapt if needed
    pairs = df.rdd.map(lambda r: (r[key_col], 1)).mapPartitions(part_counts)
    return pairs.reduceByKey(lambda a,b: a+b).collect()

if __name__ == "__main__":
    spark = SparkSession.builder.master("local[*]").appName("partial_agg_wrapper").getOrCreate()
    df = spark.read.csv("data/vendas_medium.csv", header=True, inferSchema=True)
    print("DataFrame groupBy count (sample):")
    df_groupby_count(df, 'mes').show(5)
    print("RDD reduceByKey count (sample):")
    print(rdd_reducebykey_count(df, 'mes')[:10])
    spark.stop()
