"""
09_preaggregate_map_side.py

Demonstra pre-aggregation (map-side combine):
- Agregar localmente antes do shuffle reduz o volume de dados que será movido
- Spark já aplica combiners em muitos casos, mas é importante estruturar o job
  para aproveitar agregações locais quando possível
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as _sum

spark = SparkSession.builder.appName("PreAggregate").master("local[*]").getOrCreate()

df = spark.read.csv("data/vendas_medium.csv", header=True, inferSchema=True)

# Exemplo: somar valores por mês antes de um join pesado
# groupBy + agg: Spark fará combine localmente (map-side combine) antes do shuffle
preagg = df.groupBy("mes").agg(_sum(col("valor")).alias("total_valor"))

print("=== Pre-aggregation por mês (amostra) ===")
preagg.show(20, truncate=False)

print("\n--- Plano da pre-aggregation ---")
preagg.explain(True)

spark.stop()
