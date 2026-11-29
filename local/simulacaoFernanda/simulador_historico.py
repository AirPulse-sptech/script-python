"""Gera sessões Bronze históricas de FMC com alertas garantidos, sem esperar o tempo dos voos."""

import argparse
import csv
import json
import os
import random
import sys
import time as relogio
from datetime import date, datetime, time, timedelta, timezone
from io import StringIO
from itertools import accumulate
from pathlib import Path
from zoneinfo import ZoneInfo

# Evita que a importação do módulo local gere arquivos .pyc.
sys.dont_write_bytecode = True

from dados_simulador import COLUNAS, CPU_NUCLEOS, FASES, FLASH_TOTAL, FMCs, LIMITES, RAM_TOTAL


FINS_DE_FASE = tuple(accumulate(fase["min"] * 60 for fase in FASES))
DURACAO_VOO = timedelta(seconds=FINS_DE_FASE[-1])
INDICE_CRUZEIRO = next(i for i, fase in enumerate(FASES) if fase["nome"] == "CRUISE")
INICIO_CRUZEIRO = FINS_DE_FASE[INDICE_CRUZEIRO - 1]
FIM_CRUZEIRO = FINS_DE_FASE[INDICE_CRUZEIRO]
CPU_POR_FASE = {
    "PREFLIGHT": 35, "TAXI_OUT": 33, "CLIMB": 45, "CRUISE": 30,
    "DESCENT": 48, "APPROACH": 60, "TAXI_IN": 35, "DONE": 25,
}

# Cada cenário gera um tipo de evento diferente na Gold:
# ATENCAO -> ABERTURA + ENCERRAMENTO
# CRITICO -> ABERTURA + REBAIXAMENTO + ENCERRAMENTO
# ESCALONAMENTO -> ABERTURA (atenção) + ESCALONAMENTO (crítico) + REBAIXAMENTO + ENCERRAMENTO
# Com o padrão de 7 incidentes, cada cenário aparece uma vez.
INCIDENTES = (
    ("CPU", "ATENCAO"), ("RAM", "CRITICO"), ("DISCO", "ATENCAO"),
    ("CPU", "CRITICO"), ("RAM", "ATENCAO"), ("DISCO", "CRITICO"),
    ("CPU", "ESCALONAMENTO"),
)

# A Gold confirma um nível após 3 leituras consecutivas e só encerra quando o
# valor cai mais de 5 pontos abaixo do limite. As folgas abaixo garantem isso.
PERSISTENCIA_GOLD = 3
SUBIDA_ATENCAO_S = 75
DESCIDA_S = 30
CRESCIMENTO_FLASH_DIA = 0.0025  # 0,25 ponto percentual de ocupação por dia


def gerar_cronograma(inicio, fim, fmcs, seed):
    voos = []
    for fmc in fmcs:
        # O voo recente dá ao painel pontos mesmo na janela de uma hora.
        recente = fim - DURACAO_VOO - timedelta(minutes=5 + fmc["id"] * 2)
        dia = inicio.date()
        while dia <= fim.date():
            rng = random.Random(f"agenda/{seed}/{fmc['aeronave']}/{dia}")
            horario = datetime.combine(dia, time(rng.randint(7, 17), rng.randrange(60)), tzinfo=fim.tzinfo)
            em_manutencao = fmc["status"] == "MANUTENCAO"
            if (not em_manutencao or dia.toordinal() % 4 == 0) and inicio <= horario <= recente - DURACAO_VOO:
                voos.append((horario, fmc))
            dia += timedelta(days=1)
        voos.append((recente, fmc))
    return sorted(voos, key=lambda voo: (voo[0], voo[1]["id"]))


def cenarios_possiveis(fmc):
    return [cenario for cenario in INCIDENTES if fmc["componentes"].get(cenario[0], False)]


def planejar_incidentes(voos, quantidade, seed):
    """Distribui os incidentes pelo período e reserva o voo mais recente para um deles."""
    if quantidade == 0:
        return {}
    if quantidade < 0 or quantidade > len(voos):
        raise ValueError("A quantidade de incidentes deve caber nos voos disponíveis.")
    rng = random.Random(f"incidentes/{seed}")
    posicoes = []
    anteriores = quantidade - 1
    for indice in range(anteriores):
        inicio = indice * (len(voos) - 1) // anteriores
        fim = (indice + 1) * (len(voos) - 1) // anteriores
        posicoes.append(rng.randrange(inicio, fim))
    # O voo mais recente fica com um incidente para aparecer na janela atual do painel.
    posicoes.append(len(voos) - 1)

    ocorrencias = {}
    for indice, posicao in enumerate(posicoes):
        possibilidades = cenarios_possiveis(voos[posicao][1])
        if not possibilidades:
            raise ValueError(f"Nenhum componente monitorado disponível no voo {posicao}.")
        # Percorre os cenários em ordem para cobrir todos os tipos de evento.
        ocorrencias[posicao] = possibilidades[indice % len(possibilidades)]
    return ocorrencias


def janela_incidente(fmc, inicio, intervalo, seed, nivel):
    """Calcula início, troca de nível e duração do incidente em segundos desde a decolagem do voo."""
    rng = random.Random(f"incidente/{seed}/{fmc['hostname']}/{inicio.isoformat()}")
    # Tempo mínimo para três leituras consecutivas no mesmo nível, com folga.
    confirmar = PERSISTENCIA_GOLD * intervalo + 60
    subida = SUBIDA_ATENCAO_S if nivel in ("ATENCAO", "ESCALONAMENTO") else intervalo
    troca = None
    if nivel == "ESCALONAMENTO":
        troca = subida + max(rng.randint(120, 180), confirmar)
        minimo = troca + confirmar
    else:
        minimo = subida + confirmar
    duracao = max(rng.randint(240, 390), minimo) + DESCIDA_S
    ultimo_inicio = FIM_CRUZEIRO - duracao - 5 * 60
    inicio_s = INICIO_CRUZEIRO + rng.randint(5 * 60, max(5 * 60, ultimo_inicio - INICIO_CRUZEIRO))
    return {"inicio_s": inicio_s, "subida": subida, "troca": troca, "duracao": duracao}


def alvo_incidente(componente, nivel):
    limites = LIMITES[componente]
    atencao = (limites["atencao"] + limites["critico"]) / 2
    critico = min(99.0, limites["critico"] + 7)
    return atencao, critico


def amostras_voo(fmc, inicio, intervalo, seed, inicio_periodo, incidente=None):
    hostname = fmc["hostname"]
    rng = random.Random(f"voo/{seed}/{hostname}/{inicio.isoformat()}")
    perfil = random.Random(f"perfil/{seed}/{hostname}")
    desvio_cpu = perfil.uniform(-6, 8) - (5 if fmc["tipo"] == "SPARE" else 0) + rng.uniform(-3, 3)
    desvio_ram = perfil.uniform(-3, 6) + rng.uniform(-1.5, 1.5)
    # A flash é persistente: parte do nível do FMC e cresce devagar ao longo dos dias.
    dias = max(0.0, (inicio - inicio_periodo).total_seconds() / 86400)
    flash_normal = FLASH_TOTAL * (perfil.uniform(0.22, 0.45) + CRESCIMENTO_FLASH_DIA * dias
                                  + rng.uniform(-0.01, 0.01))
    taxa_flash = perfil.randint(110, 220)
    inicio_utc = inicio.astimezone(timezone.utc)
    base = {
        "hostname": hostname, "placa_nome": fmc["nome"], "origem": "SIMULADA_BANCADA",
        "fator_tempo": 1, "modo_execucao": "voo", "intervalo_coleta_s": intervalo,
        "sessao_origem": inicio.strftime("VOO-%Y%m%dT%H%M%S.%f%z"),
    }
    cpu_ativo, ram_ativa, flash_ativa = (fmc["componentes"][c] for c in ("CPU", "RAM", "DISCO"))
    componente = nivel = janela = None
    if incidente:
        componente, nivel = incidente
        janela = janela_incidente(fmc, inicio, intervalo, seed, nivel)
        alvo_atencao, alvo_critico = alvo_incidente(componente, nivel)

    ruido_cpu = ruido_ram = 0.0
    io_leitura = io_escrita = flash_anterior = 0
    indice_fase = 0
    for seq, segundos in enumerate(range(0, FINS_DE_FASE[-1], intervalo), 1):
        while segundos >= FINS_DE_FASE[indice_fase]:
            indice_fase += 1
        fase = FASES[indice_fase]
        ruido_cpu = 0.82 * ruido_cpu + rng.uniform(-2, 2)
        ruido_ram = 0.92 * ruido_ram + rng.uniform(-0.35, 0.35)
        cpu = min(68, max(0, CPU_POR_FASE.get(fase["nome"], fase["cpu"]) + desvio_cpu + ruido_cpu))
        ram = max(0, fase["ram"] + desvio_ram + ruido_ram)
        escrita_normal = intervalo * max(0, taxa_flash + rng.randint(-30, 30)) if segundos else 0
        flash_normal += escrita_normal
        flash = flash_normal

        if componente:
            desde = segundos - janela["inicio_s"]
            if nivel == "ESCALONAMENTO":
                alvo = alvo_critico if desde >= janela["troca"] else alvo_atencao
            else:
                alvo = alvo_critico if nivel == "CRITICO" else alvo_atencao
            # Pequena oscilação, sempre dentro da faixa do nível planejado.
            alvo = min(99.5, alvo + rng.uniform(-1.2, 1.2))
            intensidade = max(0, min(1, desde / janela["subida"], (janela["duracao"] - desde) / DESCIDA_S))
            if componente == "CPU":
                cpu += (alvo - cpu) * intensidade
            elif componente == "RAM":
                ram += (alvo - ram) * intensidade
            else:
                flash += (FLASH_TOTAL * alvo / 100 - flash) * intensidade

        flash_extra = int(flash - flash_normal)
        io_leitura += intervalo * rng.randint(250, 1600) if segundos else 0
        io_escrita += escrita_normal + max(0, flash_extra - flash_anterior)
        flash_anterior = flash_extra
        ram_bytes = int(RAM_TOTAL * min(ram, 100) / 100)
        row = {
            **base, "timestamp_utc": (inicio_utc + timedelta(seconds=segundos)).isoformat(),
            "seq": seq, "uptime_proc_s": segundos, "fase": fase["nome"],
            "qtd_tarefas": round(45 + cpu * 0.8 + rng.randint(-4, 4)),
        }
        if cpu_ativo:
            row.update(cpu_percent=round(cpu * CPU_NUCLEOS, 2), cpu_nucleos=CPU_NUCLEOS,
                       cpu_pct_host=round(cpu, 2), cpu_semantica="soma_percentual_por_nucleo")
        if ram_ativa:
            row.update(ram_usada_bytes=ram_bytes, ram_baseline_bytes=0, ram_total_bytes=RAM_TOTAL,
                       ram_disponivel_bytes=RAM_TOTAL - ram_bytes, ram_baseline_fonte="SEM_SUBTRACAO",
                       ram_medicao_tipo="RSS_PROCESSO")
        if flash_ativa:
            row.update(flash_usada_bytes=int(flash), flash_total_bytes=FLASH_TOTAL,
                       io_leitura_contador_acum=io_leitura, io_escrita_contador_acum=io_escrita,
                       io_leitura_unidade="bytes", io_escrita_unidade="bytes")
        yield row


def configurar_s3():
    import boto3
    from dotenv import load_dotenv

    load_dotenv(Path(__file__).resolve().parents[2] / "config" / ".env", override=True)
    bucket = os.getenv("BUCKET_NAME") or os.getenv("S3_BUCKET_NAME")
    if not bucket:
        raise ValueError("Defina BUCKET_NAME ou S3_BUCKET_NAME no config/.env.")

    configuracao = {"region_name": os.getenv("AWS_REGION", "us-east-1")}
    for campo in ("aws_access_key_id", "aws_secret_access_key", "aws_session_token"):
        valor = os.getenv(campo.upper()) or os.getenv(campo)
        if valor:
            configuracao[campo] = valor
    if len(configuracao) > 1 and not {"aws_access_key_id", "aws_secret_access_key"} <= configuracao.keys():
        raise ValueError("Configure as duas chaves AWS ou use um perfil ou uma role IAM.")
    prefixo = os.getenv("S3_PREFIXO_BRONZE", "01-bronze").strip("/")
    return boto3.client("s3", **configuracao), bucket, prefixo


def publicar_voo(s3, bucket, prefixo, fmc, inicio, intervalo, seed, inicio_periodo, incidente):
    sessao = inicio.strftime("%Y%m%dT%H%M%S%z")
    hostname = fmc["hostname"]
    base = f"{prefixo}/hostname={hostname}/sessao={sessao}/bronze_bruto_{hostname}_{sessao}"
    chave_csv = f"{base}.csv"
    with StringIO(newline="") as arquivo:
        writer = csv.DictWriter(arquivo, fieldnames=COLUNAS, delimiter=";")
        writer.writeheader()
        writer.writerows(amostras_voo(fmc, inicio, intervalo, seed, inicio_periodo, incidente))
        s3.put_object(Bucket=bucket, Key=chave_csv, Body=arquivo.getvalue().encode("utf-8"),
                      ContentType="text/csv; charset=utf-8")
    manifesto = f"{prefixo}/manifestos/hostname={hostname}/bronze_ativo.json"
    estado = {
        "bucket": bucket, "chave_s3": chave_csv, "s3_uri": f"s3://{bucket}/{chave_csv}",
        "chave_manifesto_s3": manifesto, "hostname": hostname,
        "sessao_id": inicio.strftime("VOO-%Y%m%dT%H%M%S.%f%z"),
        "modo": "simulado", "estado_coleta": "CONCLUIDA",
        "atualizado_em_utc": datetime.now(timezone.utc).isoformat(), "data_inicio": inicio.isoformat(),
    }
    # O marcador _concluido.json vai por último: é ele que aciona a Lambda Bronze -> Silver.
    for chave, dados in ((manifesto, estado), (f"{base}_concluido.json", {"chave_s3": chave_csv})):
        s3.put_object(Bucket=bucket, Key=chave, Body=json.dumps(dados).encode("utf-8"),
                      ContentType="application/json")
    return chave_csv


def descrever_incidente(fmc, inicio, intervalo, seed, incidente):
    componente, nivel = incidente
    janela = janela_incidente(fmc, inicio, intervalo, seed, nivel)
    comeco = inicio + timedelta(seconds=janela["inicio_s"])
    fim = inicio + timedelta(seconds=janela["inicio_s"] + janela["duracao"])
    return f"{fmc['hostname']:<14} {componente:<5} {nivel:<13} {comeco:%d/%m %H:%M}–{fim:%H:%M}"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dias", type=int, default=30, help="dias retroativos (padrão: 30)")
    parser.add_argument("--ate", type=date.fromisoformat, help="último dia em Brasília, no formato AAAA-MM-DD")
    parser.add_argument("--intervalo", type=int, default=10, help="segundos simulados entre leituras (padrão: 10)")
    parser.add_argument("--incidentes", type=int, default=len(INCIDENTES),
                        help=f"total de falhas planejadas (padrão: {len(INCIDENTES)}, um de cada cenário)")
    parser.add_argument("--pausa", type=float, default=0.0,
                        help="segundos de espera entre sessões, para a ETL processar em ordem (padrão: 0)")
    parser.add_argument("--seed", type=int, default=12345)
    args = parser.parse_args()
    if args.dias < 1 or not 1 <= args.intervalo <= 60 or args.incidentes < 0 or args.pausa < 0:
        parser.error("Informe --dias >= 1, --intervalo entre 1 e 60, --incidentes >= 0 e --pausa >= 0.")

    brasilia = ZoneInfo("America/Sao_Paulo")
    fim = datetime.now(brasilia).replace(second=0, microsecond=0)
    if args.ate:
        if args.ate > fim.date():
            parser.error("--ate deve ser uma data de hoje ou do passado.")
        if args.ate < fim.date():
            fim = datetime.combine(args.ate + timedelta(days=1), time.min, tzinfo=brasilia)
    inicio = fim - timedelta(days=args.dias)
    fmcs = [fmc for fmc in FMCs if fmc["status"] != "INATIVO" and any(fmc["componentes"].values())]
    voos = gerar_cronograma(inicio, fim, fmcs, args.seed)
    if args.incidentes > len(voos):
        parser.error(f"Há {len(voos)} voos para distribuir os incidentes.")
    incidentes = planejar_incidentes(voos, args.incidentes, args.seed)
    try:
        s3, bucket, prefixo = configurar_s3()
    except ValueError as erro:
        parser.error(str(erro))

    print(f"{len(voos)} voos, {len(fmcs)} FMCs monitorados e {len(incidentes)} incidentes planejados.")
    print(f"Período em Brasília: {inicio:%d/%m/%Y %H:%M} a {fim:%d/%m/%Y %H:%M}.")
    print("Incidentes (horário de Brasília):")
    for i in sorted(incidentes):
        data, fmc = voos[i]
        print("  ", descrever_incidente(fmc, data, args.intervalo, args.seed, incidentes[i]))
    for i, (data, fmc) in enumerate(voos):
        chave = publicar_voo(s3, bucket, prefixo, fmc, data, args.intervalo, args.seed, inicio,
                             incidentes.get(i))
        print(f"[{i + 1}/{len(voos)}] s3://{bucket}/{chave}")
        if args.pausa and i < len(voos) - 1:
            relogio.sleep(args.pausa)


if __name__ == "__main__":
    main()
