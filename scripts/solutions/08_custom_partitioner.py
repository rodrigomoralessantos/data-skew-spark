"""
08_custom_partitioner.py

Exemplo conceitual de particionador customizado usando RDDs.
- DataFrames não expõem diretamente API de particionador customizado para joins,
  mas RDDs permitem definir uma função de particionamento.
- Este script mostra a ideia: tratar 'Novembro' com mais partições para espalhar carga.

Observação: em produção, prefira usar repartition com expressão de hash ou salting
em DataFrames; particionadores customizados são mais comuns em RDD-based pipelines.
"""

from pyspark.sql import SparkSession
from pyspark.rdd import portable_hash

spark = SparkSession.builder.appName("CustomPartitioner").master("local[*]").getOrCreate()
sc = spark.sparkContext

# Lê dataset
df = spark.read.csv("data/vendas_medium.csv", header=True, inferSchema=True)

# Converte para RDD de pares (key, value)
rdd = df.rdd.map(lambda row: (row['mes'], row))

# Exemplo de função de particionamento customizada (conceitual)
def partition_func(key):
    """
    Se a chave for 'Novembro', retorna um hash mod maior para espalhar em mais partições.
    Caso contrário, usa número menor de partições.
    """
    if key == "Novembro":
        return abs(portable_hash(key)) % 50  # mais partições para Novembro
    else:
        return abs(portable_hash(key)) % 12  # partições padrão

# Observação: para aplicar um particionador customizado em RDDs, usar partitionBy com Partitioner.
# Em DataFrames, use repartition com expressão de hash ou salting.
print("Este script é conceitual. Em DataFrames, prefira repartition/salting para mitigar skew.")

spark.stop()
