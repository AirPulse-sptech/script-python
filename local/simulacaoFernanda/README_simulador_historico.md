# Simulação histórica da Fernanda

O `simulador_historico.py` gera sessões Bronze de voos passados sem esperar a duração real, no mesmo formato da `simulacaoThays`. O padrão cobre 30 dias, amostra a cada 10 segundos e planeja **7 incidentes**, um de cada cenário abaixo. Os cenários são determinísticos com `--seed`.

| Cenário | Eventos gerados na Gold |
| --- | --- |
| CPU em atenção | `ABERTURA` → `ENCERRAMENTO` |
| RAM em crítico | `ABERTURA` (crítico) → `REBAIXAMENTO` → `ENCERRAMENTO` |
| Disco/flash em atenção | `ABERTURA` → `ENCERRAMENTO` |
| CPU em crítico | `ABERTURA` (crítico) → `REBAIXAMENTO` → `ENCERRAMENTO` |
| RAM em atenção | `ABERTURA` → `ENCERRAMENTO` |
| Disco/flash em crítico | `ABERTURA` (crítico) → `REBAIXAMENTO` → `ENCERRAMENTO` |
| CPU com escalonamento | `ABERTURA` (atenção) → `ESCALONAMENTO` (crítico) → `REBAIXAMENTO` → `ENCERRAMENTO` |

Um incidente sempre cai no voo mais recente, para aparecer na janela atual do painel. Antes de enviar os arquivos, o script lista no terminal cada incidente com o FMC, o componente, o nível e o horário em Brasília.

Os dados de placa, host e limites vêm de `dados_simulador.py` e batem com o `scriptBd.sql` do site. A Silver usa os limites do MySQL para classificar cada leitura, e a Gold confirma um nível depois de três leituras seguidas.

## Correções em relação à simulação da Thays

- **Leituras `OFF` removidas.** As leituras zeradas entre voos usavam cadência de 60 s, enquanto o voo usa 10 s. A Gold não calcula a saúde quando a última hora mistura duas cadências, então todas as placas apareciam como `SEM_DADOS` e com CPU, RAM e flash em 0 %. Agora o FMC desligado não envia leituras, como o agente real.
- **Flash persistente.** A ocupação da flash parte do nível de cada FMC e cresce cerca de 0,25 ponto por dia. Ela não cai mais para 0 % entre voos, o que deixa a variação diária e a previsão de disco coerentes.
- **Todos os cenários.** Os cenários de RAM crítica e de escalonamento (atenção → crítico) foram incluídos.
- **Crítico sem abertura falsa em atenção.** A subida do crítico dura um intervalo de coleta, então nenhum `--intervalo` deixa três leituras seguidas em atenção antes do crítico.
- **Duração calculada pelo intervalo.** Cada nível fica ativo por pelo menos três leituras mais uma folga, e o incidente inteiro termina dentro do cruzeiro, mesmo com `--intervalo 60`.
- **Valores com oscilação.** Durante o incidente, os valores oscilam dentro da faixa do nível em vez de ficarem fixos num único número.
- **Opção `--pausa`.** Espera alguns segundos entre as sessões, para as Lambdas processarem os voos em ordem e a Gold encontrar o histórico anterior.

## Executar

Na raiz do repositório, configure as credenciais e `BUCKET_NAME` (ou `S3_BUCKET_NAME`) em `config/.env` e rode:

```powershell
python -B local/simulacaoFernanda/simulador_historico.py
```

Exemplo com período menor, intervalo de 5 s e pausa entre as sessões:

```powershell
python -B local/simulacaoFernanda/simulador_historico.py --dias 7 --ate 2026-11-26 --intervalo 5 --incidentes 7 --pausa 3 --seed 42
```

| Opção | Padrão | Uso |
| --- | --- | --- |
| `--dias` | 30 | Quantidade de dias retroativos |
| `--ate` | hoje | Último dia em Brasília, no formato `AAAA-MM-DD` |
| `--intervalo` | 10 | Segundos simulados entre leituras, de 1 a 60 |
| `--incidentes` | 7 | Total de falhas. Os cenários se repetem em ordem e `0` gera voos sem falhas. |
| `--pausa` | 0 | Segundos de espera entre as sessões enviadas |
| `--seed` | 12345 | Com os mesmos dados, período e seed, a agenda e os valores se repetem |

A publicação de cada sessão grava o CSV, o manifesto e, por último, o marcador `_concluido.json`, que aciona a ETL.
