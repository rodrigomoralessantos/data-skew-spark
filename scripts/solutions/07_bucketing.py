"""
07_bucketing.py

Exemplo de bucketing:
- Bucketing escreve dados em buckets (arquivos) por uma coluna (ex.: mes)
- Quando ambas as tabelas são bucketed com o mesmo número de buckets e coluna,
  joins podem evitar shuffle pesado

Observação: bucketing é mais efetivo em tabelas persistidas (Hive/Metastore) e
quando ambos os lados do join usam o mesmo esquema de bucketing.
Este script é ilustrativo e escreve uma tabela bucketed no catálogo local.
"""

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("BucketingExample").master("local[*]").getOrCreate()

# Lê dataset pequeno para exemplo
df = spark.read.csv("data/vendas_small.csv", header=True, inferSchema=True)

# Escreve tabela bucketed no catálogo (exemplo)
# bucketBy e saveAsTable funcionam melhor com um metastore (Hive). Em ambientes locais,
# o comportamento pode variar; este exemplo é ilustrativo.
df.write.mode("overwrite").bucketBy(12, "mes").saveAsTable("vendas_bucketed")

print("Tabela bucketed criada no catálogo local (verifique em ambiente com metastore para benefícios reais).")

spark.stop()
