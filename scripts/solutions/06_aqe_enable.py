"""
06_aqe_enable.py

Demonstra como habilitar Adaptive Query Execution (AQE) no Spark 3.x.
AQE re-optimiza o plano em tempo de execução e pode:
- Coalescer partições pequenas
- Dividir partições muito grandes (split skewed partitions)
- Converter joins para estratégias melhores (ex.: broadcast)

Este script habilita AQE e executa um join que pode sofrer skew.
"""

from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("AQE_Example") \
    .master("local[*]") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
    .config("spark.sql.adaptive.skewJoin.enabled", "true") \
    .getOrCreate()

# Lê dataset
df = spark.read.csv("data/vendas_medium.csv", header=True, inferSchema=True)

# Tabela pequena de lookup para join
lookup = spark.createDataFrame([("Novembro","promo_nov")], ["mes","promo"])

# Join que pode sofrer skew; com AQE habilitado, Spark pode aplicar otimizações em runtime
joined = df.join(lookup, "mes", "left")

print("--- Plano inicial com AQE habilitado (explain) ---")
joined.explain(True)

# Força execução para que AQE atue e possamos observar logs/plano final
print("Executando contagem para acionar AQE...")
joined.count()

spark.stop()
