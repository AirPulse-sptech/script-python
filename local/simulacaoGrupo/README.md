# Simulação do grupo

Execute os comandos na raiz da pasta `projeto`.

## Instalar as dependências

```powershell
python -m pip install -r script-python/local/requirements.txt
```

## Testar um dia localmente

```powershell
python script-python/local/simulacaoGrupo/simulador_grupo.py --dias 1
```

Os CSVs e os arquivos de sessão ficam em `bronze-grupo/`.

Para deixar o incidente mais recente aberto nas últimas leituras, acrescente `--alerta-aberto`:

```powershell
python script-python/local/simulacaoGrupo/simulador_grupo.py --dias 1 --alerta-aberto
```

## Publicar no S3

Configure o bucket e o acesso à AWS em `script-python/config/.env`. O comando abaixo publica 30 dias de histórico, com leituras a cada 10 segundos durante os voos.

```powershell
python script-python/local/simulacaoGrupo/simulador_grupo.py --s3
```
