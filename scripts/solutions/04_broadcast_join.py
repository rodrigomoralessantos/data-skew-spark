"""
04_broadcast_join.py

Demonstra Broadcast Join:
- Quando uma das tabelas do join é pequena, podemos 'broadcast' (enviar em memória)
  para todos os executores, evitando shuffle do lado pequeno.
- Mostra plano e contagens para verificar que Spark escolheu BroadcastHashJoin.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import broadcast

spark = SparkSession.builder.appName("BroadcastJoin").master("local[*]").getOrCreate()

# Lê dataset grande
df = spark.read.csv("data/vendas_medium.csv", header=True, inferSchema=True)

# Cria tabela de lookup pequena (ex.: promo por mês)
lookup = spark.createDataFrame([
    ("Janeiro","promo_jan"),
    ("Fevereiro","promo_fev"),
    ("Marco","promo_mar"),
    ("Abril","promo_abr"),
    ("Maio","promo_mai"),
    ("Junho","promo_jun"),
    ("Julho","promo_jul"),
    ("Agosto","promo_ago"),
    ("Setembro","promo_set"),
    ("Outubro","promo_out"),
    ("Novembro","promo_nov"),
    ("Dezembro","promo_dez")
], ["mes","promo"])

# Força broadcast: Spark enviará 'lookup' para todos executores em memória
joined = df.join(broadcast(lookup), "mes")

# Mostrar contagem por promo e plano do join
joined.groupBy("promo").count().show(20, truncate=False)
print("\n--- Plano do join com broadcast ---")
joined.explain(True)

# Atenção: broadcast só é seguro se a tabela pequena couber na memória dos executores.
spark.stop()
