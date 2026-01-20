"""
02_repartition_coalesce.py

Demonstra duas operações de particionamento:
- repartition: força shuffle e redistribui dados por chave/partições
- coalesce: reduz número de partições sem shuffle completo (mais barato)

Inclui inspeção da contagem por partição usando RDD.mapPartitionsWithIndex
para que o estudante veja a distribuição física dos registros entre partições.
"""

from pyspark.sql import SparkSession
from pyspark.sql import Row

# Função auxiliar para contar registros por partição (usando RDD)
def count_per_partition(idx, iterator):
    """
    idx: índice da partição
    iterator: iterador sobre as linhas da partição
    Retorna um gerador com tupla (partIndex, count)
    """
    c = sum(1 for _ in iterator)
    yield (idx, c)

spark = SparkSession.builder.appName("RepartitionCoalesce").master("local[*]").getOrCreate()

# Lê dataset (ajuste para small/medium/large conforme necessidade)
df = spark.read.csv("data/vendas_medium.csv", header=True, inferSchema=True)

# repartition: cria N partições baseadas na coluna 'mes'
# Esta operação provoca shuffle: dados são redistribuídos entre executores
# Uso típico: balancear dados por chave quando há skew
num_partitions = 12
df_repart = df.repartition(num_partitions, "mes")

# Converte para RDD para inspecionar contagem por partição
rdd_repart = df_repart.rdd
part_counts_repart = rdd_repart.mapPartitionsWithIndex(count_per_partition).collect()
print("Contagem por partição após repartition (partIndex, count):")
print(part_counts_repart)

# coalesce: reduz o número de partições sem causar shuffle completo
# Útil quando queremos diminuir paralelismo ou consolidar arquivos
df_coal = df.coalesce(6)
rdd_coal = df_coal.rdd
part_counts_coal = rdd_coal.mapPartitionsWithIndex(count_per_partition).collect()
print("Contagem por partição após coalesce (partIndex, count):")
print(part_counts_coal)

# Mostrar planos físicos para entender diferenças (explain)
print("\n--- Plano: repartition -> groupBy ---")
df_repart.groupBy("mes").count().explain(True)

print("\n--- Plano: coalesce -> groupBy ---")
df_coal.groupBy("mes").count().explain(True)

spark.stop()
