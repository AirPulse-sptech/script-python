"""Gera histórico simulado de 30 dias para três servidores de rede de fast food.

Produz uma leitura a cada 5 minutos para cada servidor, com picos de
utilização nos horários de almoço (11h-14h) e jantar (18h-22h). Todos os
valores são gerados matematicamente (sem ler hardware real) e gravados em
historico_simulado.csv.
"""

import csv
import math
import random
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

DIAS = 30
INTERVALO_MIN = 5
ORIGEM = "SIMULADO"
ARQUIVO_SAIDA = "historico_simulado.csv"
FUSO = ZoneInfo("America/Sao_Paulo")

# Um identificador e uma assinatura base por servidor (pequenas variações próprias).
SERVIDORES = [
    {"servidor": "srv-loja-centro", "base_cpu": 38.0, "base_ram": 52.0, "base_disco": 61.0},
    {"servidor": "srv-loja-norte", "base_cpu": 44.0, "base_ram": 47.0, "base_disco": 55.0},
    {"servidor": "srv-loja-sul", "base_cpu": 41.0, "base_ram": 55.0, "base_disco": 58.0},
]

# Janelas de pico (hora de início, hora de fim, intensidade média do pico).
PICOS = [
    (11, 14, 16.0),  # almoço
    (18, 22, 20.0),  # jantar
]


def fator_pico(hora):
    """Retorna o somatório das intensidades de pico ativas na hora informada."""
    fator = 0.0
    for inicio, fim, intensidade in PICOS:
        if inicio <= hora < fim:
            # Intensidade máxima no centro da janela, decrescendo nas bordas.
            centro = (inicio + fim) / 2
            largura = (fim - inicio) / 2
            fator += intensidade * math.exp(-((hora - centro) ** 2) / (2 * (largura / 2) ** 2))
    return fator


def gerar_leituras():
    rng = random.Random(12345)
    agora = datetime.now(FUSO).replace(second=0, microsecond=0)
    inicio = agora - timedelta(days=DIAS)

    leituras = []
    passo = timedelta(minutes=INTERVALO_MIN)
    instante = inicio
    while instante < agora:
        hora = instante.hour + instante.minute / 60
        pico = fator_pico(int(hora))
        for servidor in SERVIDORES:
            # Variação própria do servidor + ruído aleatório.
            desvio_cpu = rng.uniform(-5, 5)
            desvio_ram = rng.uniform(-4, 4)
            desvio_disco = rng.uniform(-3, 3)

            cpu = min(100.0, max(0.0, servidor["base_cpu"] + pico + desvio_cpu + rng.uniform(-3, 3)))
            ram = min(100.0, max(0.0, servidor["base_ram"] + pico * 0.6 + desvio_ram + rng.uniform(-2, 2)))
            disco = min(100.0, max(0.0, servidor["base_disco"] + pico * 0.3 + desvio_disco + rng.uniform(-1, 1)))

            leituras.append({
                "data_hora": instante.astimezone(timezone.utc).isoformat(),
                "servidor": servidor["servidor"],
                "cpu_percent": round(cpu, 2),
                "ram_percent": round(ram, 2),
                "disco_percent": round(disco, 2),
                "origem": ORIGEM,
            })
        instante += passo
    return leituras


def main():
    leituras = gerar_leituras()
    colunas = ["data_hora", "servidor", "cpu_percent", "ram_percent", "disco_percent", "origem"]
    with open(ARQUIVO_SAIDA, "w", newline="", encoding="utf-8") as arquivo:
        escritor = csv.DictWriter(arquivo, fieldnames=colunas, delimiter=";")
        escritor.writeheader()
        escritor.writerows(leituras)
    print(f"{len(leituras)} leituras gravadas em {ARQUIVO_SAIDA}")


if __name__ == "__main__":
    main()
