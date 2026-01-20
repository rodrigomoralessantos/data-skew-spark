# em vals colocar os valores pegos no ui suflw wirte o numetro de records
# Ações recomendadas por nível de severidade
#Leve (Max/Min < 1.5, CoV < 0.2): monitorar; 
#possivelmente ajustar spark.sql.shuffle.partitions.

#Moderado (1.5–3 ou CoV 0.2–0.5): 
#investigar chaves frequentes; aplicar partial aggregation (map-side combine) e 
#aumentar partições.

#Severo (> 3 ou CoV > 0.5): 
#identificar hot keys (diagnóstico por partição → chave), 
#aplicar salting para a(s) chave(s) dominante(s) 
#ou usar técnicas de AQE/skew hints quando disponíveis.

vals = [309906, 307216, 278870, 104004]
import math
mu = sum(vals)/len(vals)
sigma = math.sqrt(sum((x-mu)**2 for x in vals)/len(vals))
cov = sigma/mu
print("mean", mu)
print("sigma", round(sigma))
print("CoV", round(cov, 3), "->", round(cov*100,1), "%")
print("Max/Min", max(vals)/min(vals))
print("Max/Median", max(vals)/sorted(vals)[len(vals)//2])
