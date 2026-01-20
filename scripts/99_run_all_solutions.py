"""
99_run_all_solutions.py

Script mestre que executa em sequência as principais técnicas demonstradas no projeto.
Para cada técnica, imprime:
- contagem por mês (visualização do skew)
- contagem por partição quando aplicável
- plano físico (explain) para entender o que o Spark fará

Use este script para estudar comparativamente. Em datasets grandes, execute em cluster.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import broadcast, concat, lit, col

spark = SparkSession.builder.appName("RunAllSolutions").master("local[*]") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.adaptive.skewJoin.enabled", "true") \
    .getOrCreate()

# Escolha do dataset: small / medium / large
DATASET = "data/vendas_medium.csv"
df = spark.read.csv(DATASET, header=True, inferSchema=True)

print("=== 0) Visualização inicial do skew ===")
df.groupBy("mes").count().orderBy("count", ascending=False).show(20, truncate=False)
print("\nPlano do agrupamento inicial:")
df.groupBy("mes").count().explain(True)

# 1) Repartition
print("\n=== 1) Repartition por 'mes' (balanceamento via shuffle) ===")
df_repart = df.repartition(12, "mes")
df_repart.groupBy("mes").count().orderBy("count", ascending=False).show(20, truncate=False)
print("Plano (repartition -> groupBy):")
df_repart.groupBy("mes").count().explain(True)

# 2) Coalesce
print("\n=== 2) Coalesce (reduzir partições sem shuffle) ===")
df_coal = df.coalesce(6)
df_coal.groupBy("mes").count().orderBy("count", ascending=False).show(20, truncate=False)
print("Plano (coalesce -> groupBy):")
df_coal.groupBy("mes").count().explain(True)

# 3) Salting
print("\n=== 3) Salting (adicionar salt para espalhar hot key) ===")
NUM_SALTS = 10
df_salted = df.withColumn("salt", (col("venda_id") % NUM_SALTS).cast("int")) \
              .withColumn("mes_salted", concat(col("mes"), lit("_"), col("salt")))
df_salted.groupBy("mes_salted").count().orderBy("count", ascending=False).show(30, truncate=False)
print("Plano (salting -> groupBy):")
df_salted.groupBy("mes_salted").count().explain(True)

# 4) Broadcast join (quando lookup é pequeno)
print("\n=== 4) Broadcast join (lookup pequeno) ===")
lookup = spark.createDataFrame([("Novembro","promo_nov")], ["mes","promo"])
joined_broadcast = df.join(broadcast(lookup), "mes")
joined_broadcast.groupBy("promo").count().show()
print("Plano (broadcast join):")
joined_broadcast.explain(True)

# 5) Split / Replicate
print("\n=== 5) Split / Replicate (tratar hot key separadamente) ===")
hot_key = "Novembro"
df_hot = df.filter(col("mes") == hot_key)
df_rest = df.filter(col("mes") != hot_key)
print("Contagem hot key:", df_hot.count())
print("Contagem resto:", df_rest.count())
print("Plano hot aggregation:")
df_hot.groupBy("mes").count().explain(True)
print("Plano rest aggregation:")
df_rest.groupBy("mes").count().explain(True)

# 6) AQE (já habilitado via config) - mostramos plano de um join
print("\n=== 6) AQE habilitado (exemplo de join) ===")
lookup2 = spark.createDataFrame([("Novembro","promo_nov")], ["mes","promo"])
joined_aqe = df.join(lookup2, "mes", "left")
joined_aqe.explain(True)
joined_aqe.count()  # força execução para AQE atuar

# 7) Pre-aggregate (map-side combine)
print("\n=== 7) Pre-aggregate (reduzir volume antes do shuffle) ===")
preagg = df.groupBy("mes").count()
preagg.show(20, truncate=False)
preagg.explain(True)

# 8) Bloom/Semi-join (filtrar antes do join)
print("\n=== 8) Semi-join (filtrar por meses relevantes) ===")
relevant = ["Novembro","Dezembro"]
small_df = spark.createDataFrame([(m,) for m in relevant], ["mes"])
filtered = df.join(small_df, on="mes", how="semi")
filtered.groupBy("mes").count().show()

print("\n=== Execução concluída ===")
spark.stop()
