#detecta top‑K chaves (por frequência), aplica salting apenas nelas (divide em N sub‑chaves), 
# agrega e reagrupa; reduz impacto em chaves não problemáticas.

from pyspark.sql import SparkSession
from pyspark.sql.functions import floor, rand, concat, col, lit, expr
import sys

def detect_topk(df, key_col='mes', k=5):
    return [row[key_col] for row in df.groupBy(key_col).count().orderBy('count', ascending=False).limit(k).collect()]

def salted_aggregate(df, key_col='mes', topk=None, N=10):
    if topk is None:
        topk = []
    # split df into hot and rest
    hot = df.filter(col(key_col).isin(topk))
    rest = df.filter(~col(key_col).isin(topk))
    # salt only hot keys
    hot2 = hot.withColumn("salt", floor(rand() * N).cast("int"))
    hot2 = hot2.withColumn("mes_salted", concat(col(key_col), lit("_"), col("salt")))
    agg_hot = hot2.groupBy("mes_salted").count().withColumn("mes", expr("split(mes_salted, '_')[0]"))
    agg_hot_final = agg_hot.groupBy("mes").sum("count").withColumnRenamed("sum(count)", "total")
    agg_rest = rest.groupBy(key_col).count().withColumnRenamed("count", "total")
    return agg_hot_final.unionByName(agg_rest)

if __name__ == "__main__":
    path = sys.argv[1] if len(sys.argv) > 1 else "data/vendas_medium.csv"
    k = int(sys.argv[2]) if len(sys.argv) > 2 else 3
    N = int(sys.argv[3]) if len(sys.argv) > 3 else 10

    spark = SparkSession.builder.master("local[*]").appName("auto_salting").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    df = spark.read.csv(path, header=True, inferSchema=True)

    topk = detect_topk(df, 'mes', k)
    print("Top keys detected for salting:", topk)

    result = salted_aggregate(df, 'mes', topk, N)
    result.orderBy('total', ascending=False).show(50, truncate=False)

    spark.stop()
