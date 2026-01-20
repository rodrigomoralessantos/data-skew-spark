# Explicações Técnicas

## O que é Data Skew
Data skew ocorre quando uma ou poucas chaves concentram uma parcela desproporcional dos registros.
Exemplo: em um dataset de vendas por mês, se Novembro tem 30% dos registros enquanto os outros meses têm 7% cada, Novembro é uma hot key.

## Por que Data Skew prejudica pipelines
- **Stragglers**: algumas tasks processam muito mais dados e demoram muito mais, aumentando o tempo total do job.
- **Shuffle pesado**: chaves concentradas geram grandes volumes de dados a serem movidos pela rede entre executores.
- **Uso de memória**: partições grandes podem causar Out Of Memory (OOM) nos executores.
- **Ineficácia de paralelismo**: recursos ficam ociosamente esperando tasks longas terminarem.
- **Custo**: maior tempo de execução e maior uso de recursos aumentam custo em clusters gerenciados.

## Lista de técnicas de mitigação (resumo)
- Repartition por coluna
- Coalesce
- Salting (key salting) e de-salting
- Broadcast Join / Broadcast Hash Join
- Split / Replicate (tratar hot keys separadamente)
- Adaptive Query Execution (AQE)
- Skewed Join Optimization (Databricks)
- Bucketing
- Custom partitioner / Hash partitioning
- Pre-aggregate / Map-side combine
- Increase parallelism / ajustar numPartitions
- Split skewed shuffle partitions (post-shuffle split)
- Map-side join / Shuffle-free joins
- Bloom filters / semi-join
- Sampling + estatísticas + histograma para detectar hot keys
- Cache / persist quando apropriado
- Approximate algorithms quando precisão exata não é necessária

## Como escolher a técnica
- **Tamanho do dataset** e **proporção da hot key** são determinantes.
- Para tabelas pequenas de lookup, prefira broadcast join.
- Para hot keys com grande volume, prefira salting ou split/replicate.
- Habilite AQE em Spark 3.x para que o runtime aplique otimizações automáticas.
- Combine técnicas: ex.: pre-aggregate + salting + AQE.
