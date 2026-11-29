"""Gera histórico Bronze do AirPulse, com voos, períodos OFF e alertas confirmáveis."""

import argparse
import csv
import json
import random
import sys
import time as relogio
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from io import StringIO
from itertools import chain
from math import ceil, isfinite
from pathlib import Path
from tempfile import NamedTemporaryFile
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

# Reusa o gerador de voos e o cadastro da Fernanda ao executar este arquivo diretamente.
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "simulacaoFernanda"))
from dados_simulador import COLUNAS, FMCs, LIMITES
from simulador_historico import (
    DURACAO_VOO, FIM_CRUZEIRO, INCIDENTES, INICIO_CRUZEIRO,
    amostras_voo, cenarios_possiveis, configurar_s3, gerar_cronograma,
)


@dataclass(frozen=True)
class Incidente:
    componente: str
    nivel: str
    primeira_amostra: int
    percentuais: tuple[float, ...]


def programar_incidente(fmc, partida, intervalo, seed, cenario, recente, aberto=False):
    componente, nivel = cenario
    limites = LIMITES[componente]
    rng = random.Random(f"grupo/incidente/{seed}/{fmc['hostname']}/{partida.isoformat()}")
    atencao = (limites["atencao"] + limites["critico"]) / 2
    critico = min(99, limites["critico"] + 7)
    patamar = max(3, ceil(rng.randint(120, 180) / intervalo))
    alvos = []
    if nivel in ("ATENCAO", "ESCALONAMENTO"):
        alvos.extend([atencao] * patamar)
    if nivel in ("CRITICO", "ESCALONAMENTO"):
        alvos.extend([critico] * patamar)
        if not aberto:
            # Mantém uma leitura entre os limiares de recuperação antes do encerramento.
            alvos.extend([atencao - 5] * max(1, ceil(30 / intervalo)))

    fim_voo = int(DURACAO_VOO.total_seconds())
    if recente:
        primeiro, ultimo = fim_voo - 24 * 60, fim_voo - 6 * 60
    else:
        primeiro, ultimo = INICIO_CRUZEIRO + 5 * 60, FIM_CRUZEIRO - 5 * 60
    primeira_amostra = rng.randint(ceil(primeiro / intervalo), ultimo // intervalo - len(alvos))
    if aberto:
        alvos.extend([alvos[-1]] * (ceil(fim_voo / intervalo) - primeira_amostra - len(alvos)))
    percentuais = tuple(alvo + rng.uniform(-0.6, 0.6) for alvo in alvos)
    return Incidente(componente, nivel, primeira_amostra, percentuais)


def planejar_incidentes(voos, quantidade, intervalo, seed, alerta_aberto=False):
    ultimos = {fmc["hostname"]: i for i, (_, fmc) in enumerate(voos)}
    recentes = sorted(ultimos.values())
    historicos = [i for i, (_, fmc) in enumerate(voos) if i != ultimos[fmc["hostname"]]]
    qtd_recentes = max(min(quantidade, 3, len(recentes)), quantidade - len(historicos))
    qtd_historicos = quantidade - qtd_recentes
    rng = random.Random(f"grupo/agenda-incidentes/{seed}")
    escolhidos = []
    for i in range(qtd_historicos):
        inicio = i * len(historicos) // qtd_historicos
        fim = (i + 1) * len(historicos) // qtd_historicos
        escolhidos.append(historicos[rng.randrange(inicio, fim)])
    escolhidos.extend(recentes[len(recentes) - qtd_recentes:])

    planejados = {}
    for ordem, indice in enumerate(escolhidos):
        partida, fmc = voos[indice]
        possiveis = cenarios_possiveis(fmc)
        cenario = possiveis[ordem % len(possiveis)]
        planejados[indice] = programar_incidente(
            fmc, partida, intervalo, seed, cenario, indice in recentes,
            aberto=alerta_aberto and indice == escolhidos[-1],
        )
    return planejados


def amostras_desligado(modelo, inicio, fim):
    inicio = inicio.astimezone(timezone.utc)
    fim = fim.astimezone(timezone.utc)
    base = {
        **modelo, "fase": "OFF", "intervalo_coleta_s": 60, "uptime_proc_s": 0,
        "sessao_origem": inicio.strftime("OFF-%Y%m%dT%H%M%S.%f%z"), "qtd_tarefas": 0,
    }
    for coluna in ("cpu_percent", "cpu_pct_host", "ram_usada_bytes", "flash_usada_bytes",
                   "io_leitura_contador_acum", "io_escrita_contador_acum"):
        if coluna in base:
            base[coluna] = 0
    if "ram_total_bytes" in base:
        base["ram_disponivel_bytes"] = base["ram_total_bytes"]
    instante = inicio
    seq = 1
    while instante < fim:
        yield {**base, "timestamp_utc": instante.isoformat(), "seq": seq}
        instante += timedelta(minutes=1)
        seq += 1


def amostras_grupo(fmc, partida, intervalo, seed, inicio_periodo, inicio_off, incidente):
    voo = amostras_voo(fmc, partida, intervalo, seed, inicio_periodo)
    primeira = next(voo)
    yield from amostras_desligado(primeira, inicio_off, partida)

    escrita_extra = extra_anterior = 0
    for indice, linha in enumerate(chain((primeira,), voo)):
        if "flash_total_bytes" in linha:
            teto_normal = int(linha["flash_total_bytes"] * (LIMITES["DISCO"]["atencao"] - 8) / 100)
            linha["flash_usada_bytes"] = min(linha["flash_usada_bytes"], teto_normal)
        extra = 0
        if incidente:
            etapa = indice - incidente.primeira_amostra
            if 0 <= etapa < len(incidente.percentuais):
                pct = incidente.percentuais[etapa]
                if incidente.componente == "CPU":
                    linha["qtd_tarefas"] += round((pct - linha["cpu_pct_host"]) * 0.8)
                    linha["cpu_pct_host"] = round(pct, 2)
                    linha["cpu_percent"] = round(pct * linha["cpu_nucleos"], 2)
                elif incidente.componente == "RAM":
                    linha["ram_usada_bytes"] = int(linha["ram_total_bytes"] * pct / 100)
                    linha["ram_disponivel_bytes"] = linha["ram_total_bytes"] - linha["ram_usada_bytes"]
                else:
                    flash_incidente = int(linha["flash_total_bytes"] * pct / 100)
                    extra = max(0, flash_incidente - linha["flash_usada_bytes"])
                    linha["flash_usada_bytes"] = flash_incidente
        if "io_escrita_contador_acum" in linha:
            escrita_extra += max(0, extra - extra_anterior)
            linha["io_escrita_contador_acum"] += escrita_extra
            extra_anterior = extra
        yield linha


def objetos_bronze(prefixo, bucket, fmc, partida, amostras):
    hostname = fmc["hostname"]
    sessao = partida.strftime("%Y%m%dT%H%M%S%z")
    base = f"{prefixo}/hostname={hostname}/sessao={sessao}/bronze_bruto_{hostname}_{sessao}"
    csv_key = f"{base}.csv"
    with StringIO(newline="") as arquivo:
        writer = csv.DictWriter(arquivo, fieldnames=COLUNAS, delimiter=";")
        writer.writeheader()
        writer.writerows(amostras)
        yield csv_key, arquivo.getvalue().encode("utf-8"), "text/csv; charset=utf-8"
    manifesto = f"{prefixo}/manifestos/hostname={hostname}/bronze_ativo.json"
    estado = {
        "bucket": bucket, "chave_s3": csv_key, "s3_uri": f"s3://{bucket}/{csv_key}" if bucket else None,
        "chave_manifesto_s3": manifesto, "hostname": hostname,
        "sessao_id": partida.strftime("VOO-%Y%m%dT%H%M%S.%f%z"),
        "modo": "simulado", "estado_coleta": "CONCLUIDA",
        "atualizado_em_utc": datetime.now(timezone.utc).isoformat(), "data_inicio": partida.isoformat(),
    }
    yield manifesto, json.dumps(estado).encode("utf-8"), "application/json"
    yield f"{base}_concluido.json", json.dumps({"chave_s3": csv_key}).encode("utf-8"), "application/json"


def gravar_local(caminho, corpo):
    caminho.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=caminho.parent, delete=False) as arquivo:
        temporario = Path(arquivo.name)
    try:
        temporario.write_bytes(corpo)
        temporario.replace(caminho)
    finally:
        temporario.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dias", type=int, default=30, help="dias retroativos (padrão: 30)")
    parser.add_argument("--ate", type=date.fromisoformat, help="último dia em Brasília (AAAA-MM-DD)")
    parser.add_argument("--intervalo", type=int, default=10, help="segundos entre leituras em voo, de 1 a 60")
    parser.add_argument("--incidentes", type=int, help="falhas planejadas (padrão: até 7; use 0 para desativar)")
    parser.add_argument("--alerta-aberto", action="store_true", help="mantém o incidente mais recente aberto até a última leitura do voo")
    parser.add_argument("--seed", type=int, default=12345)
    destino = parser.add_mutually_exclusive_group()
    destino.add_argument("--saida", type=Path, help="pasta para salvar o Bronze (padrão: bronze-grupo)")
    destino.add_argument("--s3", action="store_true", help="publica no bucket configurado em config/.env")
    parser.add_argument("--pausa", type=float, default=0.0, help="segundos entre sessões no S3")
    args = parser.parse_args()
    if args.dias < 1 or not 1 <= args.intervalo <= 60:
        parser.error("Informe --dias >= 1 e --intervalo entre 1 e 60.")
    if not isfinite(args.pausa) or args.pausa < 0 or (args.pausa and not args.s3):
        parser.error("Informe --pausa >= 0 e use --s3 se a pausa for positiva.")

    try:
        brasilia = ZoneInfo("America/Sao_Paulo")
    except ZoneInfoNotFoundError:
        parser.error("Instale tzdata com python -m pip install tzdata.")
    fim = datetime.now(brasilia).replace(second=0, microsecond=0)
    if args.ate and args.ate > fim.date():
        parser.error("--ate deve ser uma data de hoje ou do passado.")
    if args.ate and args.ate < fim.date():
        fim = datetime.combine(args.ate + timedelta(days=1), time.min, tzinfo=brasilia)
    try:
        inicio = fim - timedelta(days=args.dias)
    except OverflowError:
        parser.error("O período informado ultrapassa o intervalo de datas suportado.")

    fmcs = [fmc for fmc in FMCs if fmc["status"] != "INATIVO" and any(fmc["componentes"].values())]
    voos = gerar_cronograma(inicio, fim, fmcs, args.seed)
    quantidade = min(len(INCIDENTES), len(voos)) if args.incidentes is None else args.incidentes
    if not 0 <= quantidade <= len(voos):
        parser.error(f"Informe --incidentes entre 0 e {len(voos)}.")
    if args.alerta_aberto and quantidade == 0:
        parser.error("--alerta-aberto exige pelo menos um incidente.")
    incidentes = planejar_incidentes(voos, quantidade, args.intervalo, args.seed, args.alerta_aberto)

    s3, bucket, prefixo = None, None, "01-bronze"
    saida = (args.saida or Path("bronze-grupo")).resolve()
    if args.s3:
        try:
            s3, bucket, prefixo = configurar_s3()
        except (ImportError, ValueError) as erro:
            parser.error(f"Falha ao configurar o S3: {erro}")

    print(f"{len(voos)} voos, {len(fmcs)} FMCs e {quantidade} incidentes.")
    print(f"Período em Brasília: {inicio:%d/%m/%Y %H:%M} a {fim:%d/%m/%Y %H:%M}.")
    for indice, incidente in sorted(incidentes.items()):
        partida, fmc = voos[indice]
        horario = partida + timedelta(seconds=incidente.primeira_amostra * args.intervalo)
        print(f"  {horario:%d/%m %H:%M}  {fmc['hostname']}  {incidente.componente}  {incidente.nivel}")

    fim_por_host = {}
    for indice, (partida, fmc) in enumerate(voos):
        host = fmc["hostname"]
        inicio_off = fim_por_host.get(host, inicio)
        amostras = amostras_grupo(fmc, partida, args.intervalo, args.seed, inicio, inicio_off, incidentes.get(indice))
        # O marcador vai por último, depois que o Bronze e o manifesto estão disponíveis.
        for chave, corpo, tipo in objetos_bronze(prefixo, bucket, fmc, partida, amostras):
            if s3 is not None:
                s3.put_object(Bucket=bucket, Key=chave, Body=corpo, ContentType=tipo)
            else:
                gravar_local(saida / chave, corpo)
        fim_por_host[host] = partida + DURACAO_VOO
        print(f"[{indice + 1}/{len(voos)}] {host} {partida:%d/%m %H:%M}")
        if s3 is not None and args.pausa and indice + 1 < len(voos):
            relogio.sleep(args.pausa)

    print(f"Bronze salvo em {f's3://{bucket}/{prefixo}/' if s3 is not None else saida}.")


if __name__ == "__main__":
    main()
