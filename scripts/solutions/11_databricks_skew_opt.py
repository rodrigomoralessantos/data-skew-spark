"""
11_databricks_skew_opt.py

Script ilustrativo para ambientes Databricks:
- Algumas otimizações de skew são específicas do runtime Databricks e podem ser habilitadas
  via configurações do cluster (ex.: spark.databricks.optimizer.skewJoin.enabled)
- Este script mostra um join que, em Databricks, poderia ser otimizado automaticamente.

Atenção: para ver ganhos reais, execute em um cluster Databricks com as configs apropriadas.
"""

from pyspark.sql import SparkSession

# Em Databricks, as configurações podem ser aplicadas via spark.conf.set ou via UI do cluster.
spark = SparkSession.builder.appName("DatabricksSkewOpt").master("local[*]").getOrCreate()

df = spark.read.csv("data/vendas_medium.csv", header=True, inferSchema=True)

# Exemplo de join que pode sofrer skew
lookup = spark.createDataFrame([("Novembro","promo_nov")], ["mes","promo"])
joined = df.join(lookup, "mes", "left")

print("=== Plano do join (em Databricks o runtime pode aplicar otimizações adicionais) ===")
joined.explain(True)

spark.stop()
