# Comparativo de Cenários e Recomendações

Este documento resume recomendações por porte de ambiente e quantitativos típicos.

## Cenário Pequeno
- **Volume**: ~10k registros
- **Distribuição**: Novembro ~2k (20%)
- **Problema**: leve desbalanceamento, impacto pequeno
- **Soluções recomendadas**: coalesce, broadcast join (se lookup pequeno), pre-aggregate
- **Riscos**: usar repartition pode ser overkill (shuffle desnecessário)

## Cenário Médio
- **Volume**: ~1M registros
- **Distribuição**: Novembro ~300k (30%)
- **Problema**: skew perceptível; tarefas long tail (stragglers)
- **Soluções recomendadas**: salting, repartition por chave, AQE habilitado, pre-aggregate
- **Riscos**: salting aumenta volume e complexidade; repartition gera shuffle caro

## Cenário Grande
- **Volume**: 10M+ registros
- **Distribuição**: Novembro milhões (30%+)
- **Problema**: skew crítico; risco de OOM e long tail severo
- **Soluções recomendadas**: combinar salting + split/replicate + AQE + tuning de shuffle; considerar otimizações específicas do runtime (Databricks)
- **Riscos**: aumento de custo, complexidade operacional, necessidade de tuning fino

## Observações gerais
- Combine técnicas quando necessário (ex.: pre-aggregate + salting).
- Monitore a UI do Spark e logs para identificar partições problemáticas.
- Ajuste `spark.sql.shuffle.partitions` e memória dos executores conforme o workload.
