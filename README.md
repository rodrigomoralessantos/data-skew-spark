# Projeto Data Skew no Spark

Este projeto demonstra, de forma didática e comentada, como o **data skew** (desbalanceamento de dados por chave) afeta jobs Spark e como mitigar esse problema usando várias técnicas.

## Objetivo
- Simular um cenário de vendas mensais (Janeiro a Dezembro) onde **Novembro (Black Friday)** concentra muitos registros, gerando *data skew*.
- Fornecer scripts PySpark separados, cada um implementando uma técnica de mitigação.
- Fornecer um script mestre que executa todas as soluções e imprime contagens, planos e métricas simples para comparação.
- Entregar documentação com cenários (pequeno, médio, grande), riscos e recomendações.

## Estrutura do projeto
