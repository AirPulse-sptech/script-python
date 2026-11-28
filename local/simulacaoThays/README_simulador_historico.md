# Simulação histórica da Thays

O `simulador_historico.py` gera sessões Bronze de voos passados, sem esperar a duração real. O padrão cobre 30 dias, amostra a cada 10 segundos e planeja seis incidentes determinísticos com `--seed`: alertas de atenção e críticos em CPU, RAM ou disco/flash. Um incidente é sempre colocado no voo mais recente para aparecer na janela atual do painel. Os incidentes duram tempo suficiente para passar pela persistência de três leituras usada pela Gold.

O simulador publica um CSV por voo e os arquivos de conclusão no S3, seguindo o contrato da Lambda Bronze para Silver. Os dados de placa, host e componentes vêm de `dados_simulador.py`; a Silver usa os limites configurados no MySQL para classificar cada leitura.

## Executar

Na raiz do repositório, configure as credenciais e `BUCKET_NAME` (ou `S3_BUCKET_NAME`) em `config/.env` e rode:

```powershell
python -B local/simulacaoThays/simulador_historico.py
```

Exemplo com intervalo menor:

```powershell
python -B local/simulacaoThays/simulador_historico.py --dias 7 --ate 2026-11-26 --intervalo 5 --incidentes 4 --seed 42
```

`--ate` define o último dia em Brasília. `--incidentes 0` gera sessões sem falhas planejadas. Cada execução com os mesmos dados, período e seed repete a agenda e os valores simulados.

Entre voos, o CSV da sessao registra leituras zeradas por minuto com `fase=OFF`, ate a proxima partida daquele FMC. A publicacao de cada sessao gera o marcador `_concluido.json` que aciona a ETL.

