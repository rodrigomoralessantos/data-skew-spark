"""
10_bloom_filter_semi_join.py

Demonstra a ideia de reduzir dados antes do join usando semi-join ou filtros.
- Semi-join: mantém apenas linhas do DataFrame que têm correspondência na tabela pequena
- Bloom filters podem ser usados em engines/formatos que suportam; aqui mostramos a ideia com semi-join
"""

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("BloomFilterSemiJoin").master("local[*]").getOrCreate()

df = spark.read.csv("data/vendas_medium.csv", header=True, inferSchema=True)

# Suponha que temos uma lista pequena de meses relevantes
relevant_months = ["Novembro","Dezembro","Janeiro"]
small_df = spark.createDataFrame([(m,) for m in relevant_months], ["mes"])

# Semi-join: filtra df mantendo apenas linhas com mes presente em small_df
filtered = df.join(small_df, on="mes", how="semi")

print("=== Contagem após semi-join (filtragem por meses relevantes) ===")
filtered.groupBy("mes").count().show()

# Observação: Bloom filters são estruturas probabilísticas que podem reduzir I/O antes do join
# e são suportadas em alguns formatos/engines; aqui usamos semi-join como alternativa prática.
spark.stop()
