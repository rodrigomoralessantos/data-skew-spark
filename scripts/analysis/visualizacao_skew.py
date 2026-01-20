# scripts/01_visualizacao_skew.py
from pyspark.sql import SparkSession
from pyspark.sql.functions import spark_partition_id, count

if __name__ == "__main__":
    spark = SparkSession.builder \
        .appName("VisualizacaoDataSkew") \
        .master("local[*]") \
        .config("spark.ui.enabled", "true") \
        .config("spark.ui.port", "4040") \
        .getOrCreate()

    # reduz ruído de log
    spark.sparkContext.setLogLevel("ERROR")

    df = spark.read.csv("data/vendas_medium.csv", header=True, inferSchema=True)

    print("=== Schema ===")
    df.printSchema()

    print("\n=== Contagem por mês ===")
    df.groupBy("mes").count().orderBy("count", ascending=False).show(20, truncate=False)

    print("\n--- Plano (explain) ---")
    df.groupBy("mes").count().explain(True)

    # Reparticiona por 'mes' (simula o Exchange) e conta por partição usando Spark SQL
    # Usa spark_partition_id() para evitar problemas de serialização de funções Python
    df_repartitioned = df.repartition(12, "mes")
    part_counts_df = df_repartitioned.select(spark_partition_id().alias("partition_id")).groupBy("partition_id").count().orderBy("partition_id")
    
    print("\n--- Contagem por partição (index, total) ---")
    part_counts = part_counts_df.collect()
    for row in part_counts:
        print(f"Partição {row['partition_id']}: {row['count']} registros")

    # Obtém a URL do Spark UI
    ui_url = spark.sparkContext.uiWebUrl
    if ui_url:
        print(f"\n=== Spark UI disponível em: {ui_url} ===")
        print("(O Spark UI só está disponível enquanto o SparkContext estiver ativo)")
    else:
        print("\n=== Spark UI não está disponível ===")
        print("Tente acessar: http://localhost:4040")
        print("Se não funcionar, verifique se outra aplicação está usando a porta 4040")
    
    input("\nPressione ENTER para encerrar...")
    spark.stop()
