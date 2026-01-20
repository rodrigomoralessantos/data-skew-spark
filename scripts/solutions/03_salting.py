"""
03_salting.py

Implementa a técnica de salting (key salting) para mitigar hot keys.
- Adiciona uma coluna 'salt' derivada de venda_id % NUM_SALTS
- Cria 'mes_salted' = mes + "_" + salt
- Mostra distribuição por mes_salted e plano do join com lookup replicado

Comentários explicativos em cada passo para facilitar o entendimento.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import concat, lit, col

spark = SparkSession.builder.appName("Salting").master("local[*]").getOrCreate()

# Lê dataset
df = spark.read.csv("data/vendas_medium.csv", header=True, inferSchema=True)

# NUM_SALTS: número de sub-chaves que vamos criar para espalhar a carga da hot key
# Quanto maior NUM_SALTS, mais sub-chaves e mais paralelismo para a hot key
NUM_SALTS = 10

# Criamos coluna 'salt' usando operação aritmética: venda_id % NUM_SALTS
# cast("int") garante tipo inteiro
df_salted = df.withColumn("salt", (col("venda_id") % NUM_SALTS).cast("int")) \
              .withColumn("mes_salted", concat(col("mes"), lit("_"), col("salt")))

# Agrupamos por mes_salted para verificar se a distribuição ficou mais balanceada
print("=== Contagem por mes_salted (deve reduzir concentração em 'Novembro') ===")
df_salted.groupBy("mes_salted").count().orderBy("count", ascending=False).show(30, truncate=False)

# Exemplo de join com tabela de lookup pequena:
# Para fazer join com mes_salted, replicamos a tabela de lookup para cada salt
lookup = spark.createDataFrame([
    ("Novembro","promo_nov"),
    ("Janeiro","promo_jan")
], ["mes","promo"])

# Criamos DataFrame de salts (0..NUM_SALTS-1)
salts = spark.range(0, NUM_SALTS).toDF("salt")

# Replicamos lookup para cada salt via crossJoin e criamos mes_salted
lookup_salted = lookup.crossJoin(salts).withColumn("mes_salted", concat(col("mes"), lit("_"), col("salt")))

# Agora podemos fazer join por mes_salted sem concentrar tudo em uma única partição
joined = df_salted.join(lookup_salted, "mes_salted")

print("\n--- Plano do join com salting ---")
joined.explain(True)

# Observação: após operações que usaram mes_salted, se precisar do resultado por 'mes' original,
# faça um groupBy("mes") e agregue (de-salting).
spark.stop()
