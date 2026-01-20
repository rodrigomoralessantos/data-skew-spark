"""
05_split_replicate.py

Técnica: Split / Replicate
- Identificar chaves quentes (hot keys) e processá-las separadamente
- Processar o restante (cold keys) com a estratégia padrão
- Unir resultados ao final

Vantagem: permite aplicar estratégias específicas para hot keys (ex.: maior paralelismo,
pré-aggregação, salting) sem impactar todo o job.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder.appName("SplitReplicate").master("local[*]").getOrCreate()

df = spark.read.csv("data/vendas_medium.csv", header=True, inferSchema=True)

# Identificamos a hot key manualmente (sabemos que é 'Novembro' no dataset gerado)
hot_key = "Novembro"

# Se preferir detectar automaticamente, poderia usar df.groupBy("mes").count() e filtrar por threshold
# Aqui fazemos manualmente para simplificar o exemplo
df_hot = df.filter(col("mes") == hot_key)   # dados da hot key
df_cold = df.filter(col("mes") != hot_key)  # dados do restante

# Processamento do cold: agregação simples por mês
agg_cold = df_cold.groupBy("mes").count()

# Processamento do hot: podemos aumentar paralelismo e/ou pré-agregar por sub-chaves
# Exemplo simples: aumentar repartition e agregar
df_hot_repart = df_hot.repartition(50)  # mais partições para distribuir carga da hot key
agg_hot = df_hot_repart.groupBy("mes").count()

# Unir resultados (unionByName mantém colunas alinhadas)
final = agg_cold.unionByName(agg_hot.select("mes","count"))

print("=== Resultado final (amostra) ===")
final.orderBy("count", ascending=False).show(20, truncate=False)

print("\n--- Plano cold aggregation ---")
agg_cold.explain(True)
print("\n--- Plano hot aggregation ---")
agg_hot.explain(True)

spark.stop()
