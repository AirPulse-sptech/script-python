"""Analisa o historico simulado e plota a media de CPU por hora do dia.

Leia historico_simulado.csv (sem altera-lo), agrupa cpu_percent por hora
considerando todos os servidores e os 30 dias, calcula a media de cada uma
das 24 horas e salva o grafico em media_cpu_por_hora.png.
"""

import csv
from collections import defaultdict
from datetime import datetime, timezone

import matplotlib.pyplot as plt

ARQUIVO_CSV = "historico_simulado.csv"
ARQUIVO_SAIDA = "media_cpu_por_hora.png"
COLUNA_CPU = "cpu_percent"
COLUNA_DATA = "data_hora"
ORIGEM_ESPERADA = "SIMULADO"


def carregar_leituras(caminho):
    """Lê o CSV com a biblioteca csv e retorna as linhas como dicionarios."""
    leituras = []
    with open(caminho, newline="", encoding="utf-8") as arquivo:
        leitor = csv.DictReader(arquivo, delimiter=";")
        for linha in leitor:
            if linha.get("origem") != ORIGEM_ESPERADA:
                continue
            leituras.append(linha)
    return leituras


def media_cpu_por_hora(leituras):
    """Agrupa cpu_percent por hora do dia (0-23) e retorna medias e contagens."""
    soma_por_hora = defaultdict(float)
    qtd_por_hora = defaultdict(int)
    for linha in leituras:
        instante = datetime.fromisoformat(linha[COLUNA_DATA])
        if instante.tzinfo is not None:
            instante = instante.astimezone(timezone.utc).replace(tzinfo=None)
        hora = instante.hour
        soma_por_hora[hora] += float(linha[COLUNA_CPU])
        qtd_por_hora[hora] += 1
    medias = {hora: soma_por_hora[hora] / qtd_por_hora[hora] for hora in range(24)}
    return medias


def plotar(medias, horario_pico, media_pico):
    """Cria o grafico de linha e salva como PNG."""
    horas = list(range(24))
    valores = [medias[hora] for hora in horas]

    plt.figure(figsize=(10, 6))
    plt.plot(horas, valores, marker="o", color="tab:blue", label="Media de CPU (%)")
    plt.axvline(horario_pico, color="red", linestyle="--", alpha=0.6,
                label=f"Pico: {horario_pico}h ({media_pico:.2f}%)")
    plt.scatter([horario_pico], [media_pico], color="red", zorder=5)

    plt.title("Media de Utilizacao de CPU por Hora do Dia (Dados SIMULADOS)")
    plt.xlabel("Hora do dia (0-23)")
    plt.ylabel("Media de utilizacao da CPU (%)")
    plt.xticks(horas)
    plt.ylim(0, 100)
    plt.grid(True, alpha=0.3)
    plt.legend()
    plt.tight_layout()
    plt.savefig(ARQUIVO_SAIDA, dpi=150)
    plt.close()


def main():
    leituras = carregar_leituras(ARQUIVO_CSV)
    if not leituras:
        raise SystemExit(f"Nenhuma leitura com origem '{ORIGEM_ESPERADA}' encontrada em {ARQUIVO_CSV}.")

    medias = media_cpu_por_hora(leituras)
    horario_pico = max(medias, key=medias.get)
    media_pico = medias[horario_pico]

    print(f"Dados: {ARQUIVO_CSV} (origem: {ORIGEM_ESPERADA})")
    print(f"Horario de pico: {horario_pico}h")
    print(f"Media de utilizacao da CPU no pico: {media_pico:.2f}%")
    print("Grafico salvo em:", ARQUIVO_SAIDA)

    plotar(medias, horario_pico, media_pico)


if __name__ == "__main__":
    main()
