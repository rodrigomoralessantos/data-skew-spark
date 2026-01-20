"""
generate_data.py

Este script gera três datasets sintéticos para simular o problema de Data Skew:
- vendas_small.csv   (10 mil registros)
- vendas_medium.csv  (1 milhão de registros)
- vendas_large.csv   (10 milhões de registros)

Cada linha tem:
- mes: nome do mês (string)
- venda_id: id incremental da venda (int)
- valor: valor da venda (float)

Novembro concentra 30% dos registros para simular a Black Friday.
"""

import csv
import random
import os

# Garante que a pasta data/ existe
os.makedirs("data", exist_ok=True)

# Configurações dos cenários: (nome_arquivo, total_registros, proporcao_novembro)
SCENARIOS = [
    ("vendas_small.csv", 10_000, 0.20),     # Novembro = 20% (2k)
    ("vendas_medium.csv", 1_000_000, 0.30), # Novembro = 30% (300k)
    ("vendas_large.csv", 10_000_000, 0.30)  # Novembro = 30% (3M)
]

# Lista de meses
MESES = ["Janeiro","Fevereiro","Março","Abril","Maio","Junho",
         "Julho","Agosto","Setembro","Outubro","Novembro","Dezembro"]

def generate_file(filename, total, nov_prop):
    """
    Gera um CSV com 'total' registros.
    - filename: nome do arquivo
    - total: número total de registros
    - nov_prop: proporção de registros que serão de Novembro (0..1)
    """
    nov_count = int(total * nov_prop)       # registros de Novembro
    other_count = total - nov_count         # registros dos outros meses
    per_other = other_count // (len(MESES)-1)  # distribuição uniforme

    path = os.path.join("data", filename)
    with open(path, "w", newline='', encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["mes","venda_id","valor"])  # cabeçalho
        vid = 1

        # Gera registros para meses não-Novembro
        for m in MESES:
            if m == "Novembro":
                continue
            for _ in range(per_other):
                writer.writerow([m, vid, round(random.uniform(10,1000),2)])
                vid += 1

        # Gera Novembro com alta concentração
        for _ in range(nov_count):
            writer.writerow(["Novembro", vid, round(random.uniform(10,2000),2)])
            vid += 1

    print(f"{filename} gerado com {total} registros (Novembro={nov_count})")

if __name__ == "__main__":
    for fname, total, prop in SCENARIOS:
        generate_file(fname, total, prop)
    print("Todos os arquivos foram gerados em ./data/")
