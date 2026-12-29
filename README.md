# Qual corrida de táxi paga mais por minuto?

Um motorista vende tempo, então olhei o valor do taxímetro por minuto e não por corrida. Usei a amostra de táxi de Nova York que vem no Databricks (`samples.nyctaxi.trips`), com PySpark e SQL no Databricks Free Edition.

![Resultado](images/hero.png)

## O que encontrei

| Distância | Corridas | US$ por minuto | Minutos em média |
|---|---|---|---|
| menos de 1 milha | 5.242 | 1,02 | 5,3 |
| 1 a 3 milhas | 10.816 | 0,83 | 11,3 |
| 3 a 8 milhas | 4.026 | 0,88 | 20,4 |
| 8 milhas ou mais | 1.653 | 1,17 | 33,7 |

- Corridas de 8 milhas ou mais pagam US$ 1,17 por minuto, contra US$ 0,83 nas de 1 a 3 milhas, uns 41% a mais
- 5h é a hora que mais paga (US$ 1,32) e 18h a que menos paga (US$ 0,84), mas às 5h são só 212 corridas, contra 1.442 às 18h

## Como funciona

Três camadas: bronze (dado cru), silver (dado limpo, e toda corrida descartada guarda o motivo) e gold (valor por minuto). São 21.932 corridas = 21.737 mantidas + 195 descartadas, e o total em dinheiro também bate.

O código está em [taxi_revenue_per_minute.py](taxi_revenue_per_minute.py), um notebook que dá para importar direto no Databricks.

## Limites

- É uma amostra pequena, caberia sem Spark, usei para praticar a ferramenta
- Só o valor do taxímetro, sem gorjeta
- O tempo esperando o próximo passageiro não está no dado, então isso não é o ganho por hora do motorista
- As horas são as que estão registradas na tabela

Feito com apoio de IA (Claude).
