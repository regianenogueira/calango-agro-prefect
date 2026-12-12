# Calango Agro — monitoramento climático do seguro paramétrico (Prefect)

Neste projeto eu montei, no **Prefect 3.7.6** e rodando em Docker, o pipeline que substitui o script do notebook do analista.
Dividi a solução em dois pipelines independentes:

| Pipeline | Flow | Deployment | Como roda |
|---|---|---|---|
| Coleta | `coleta-clima` | `coleta-diaria` | todo dia às **06:00**, timezone **America/Sao_Paulo** |
| Indenização | `indenizacao-clima` | `indenizacao` | **sem agendamento**: uma Automation dispara ele quando a coleta termina com sucesso |

As evidências da execução (prints) estão no arquivo [`evidencias.pdf`](evidencias.pdf), e os prints soltos ficam em `evidencias-prints/`.

## 1. Como subir o ambiente e executar

Para rodar, eu precisei de Docker, do `.venv` do laboratório (para usar o comando `prefect` no terminal) e de uma API key do OpenWeatherMap.
A porta 4200 tem que estar livre, senão o server não sobe.

```bash
# 1) Server (Postgres + Prefect server + work pool "calango-agro")
cd prefect-scheduler
cp .env.example .env
docker compose -f docker-compose.scheduler.yml up -d
docker compose -f docker-compose.scheduler.yml ps -a      # prefect-init Exited (0); postgres e server healthy

# 2) Imagem dos workers (código dos flows DENTRO da imagem) e deployments
cd ../prefect-workers
docker compose -f docker-compose.worker.yml build
docker compose -f docker-compose.worker.yml run --rm prefect-worker python deploy.py

# 3) Três workers no work pool
docker compose -f docker-compose.worker.yml up -d --scale prefect-worker=3
```

Depois, na UI (`http://localhost:4200`), eu fiz duas configurações, uma única vez:

1. **Blocks › + › Secret**: criei o Block com o nome `openweather-api-key` e, no valor, coloquei a minha API key do OpenWeatherMap.
   A chave **só existe nesse Block**, ela não está em nenhum arquivo do repositório.
2. **Automations › +**: Trigger *Flow run state*, Flows = `coleta-clima`, Enters = `Completed` →
   Action *Run a deployment* = `indenizacao-clima › indenizacao`.

Para executar, dá para esperar as 06:00 ou rodar na hora pela UI: **Deployments › coleta-diaria › Run › Quick run**.
Quando a coleta termina em `Completed`, a Automation cria sozinha a run de `indenizacao-clima`.

Se eu mudar o código de algum flow, preciso reconstruir a imagem e registrar de novo
(`build`, `up -d --scale prefect-worker=3`, `run --rm ... python deploy.py`), porque o código fica dentro da imagem.

Para encerrar sem perder o banco: `docker compose -f docker-compose.worker.yml down` e depois
`docker compose -f docker-compose.scheduler.yml down`.

## 2. Arquitetura

```
 06:00 America/Sao_Paulo                       Docker
 ┌──────────────────────────────────────────────────────────────────────────┐
 │  Prefect server (API + UI + agendador) ──► Postgres (volume)             │
 │     │   guarda: deployments, runs, Secret Block, Variable,               │
 │     │           Blocks ResultadoDiario (resultado de cada dia),          │
 │     │           Automation                                               │
 │     ▼                                                                    │
 │  work pool "calango-agro"  ◄── polling ──  worker 1 / worker 2 / worker 3│
 │                                            (imagem com flows/ e          │
 │                                             carteira.csv dentro)         │
 └──────────────────────────────────────────────────────────────────────────┘

 coleta-clima (agendado)
   carteira.csv ─► municípios únicos ─► .map() ─► capturar_open_meteo   (chuva 30d, previsão 7d, temp)
                                              └─► capturar_openweather  (temp; chave vem do Secret Block)
   regras: diferença > 3 °C = suspeito │ falha de município = registrada │ > 20% de falhas = coleta FALHA
   grava: Block  coleta-AAAA-MM-DD   +   Variable  calango-data-ultima-coleta-ok = AAAA-MM-DD
        │
        │  estado Completed  (se a coleta falhar, NADA acontece)
        ▼
   Automation "coleta-clima Completed → run indenizacao-clima/indenizacao"
        ▼
 indenizacao-clima (sem agendamento)
   lê a Variable (data) ─► lê o Block coleta-AAAA-MM-DD ─► decide cada apólice
   grava: Block  indenizacao-AAAA-MM-DD   │   log: indenizações, alertas, conferência manual
```

Eu fiz questão de que os dois pipelines **não se chamem diretamente**. Entre eles só passa a data de referência
(uma Variable com 10 caracteres). Os dados volumosos ficam nos Blocks do dia.

Organização dos arquivos:

```
prefect-scheduler/   docker-compose.scheduler.yml, .env.example   (server + Postgres + work pool)
prefect-workers/     Dockerfile.worker, docker-compose.worker.yml, deploy.py, requirements.txt,
                     carteira.csv, flows/{comum,coleta,indenizacao}.py
```

Regras de negócio que implementei, seguindo o enunciado da atividade:

- Chuva acumulada = soma dos **30 dias anteriores a hoje**. A previsão pega **hoje + 6 dias** (7 dias no total). Os dois vêm da Open-Meteo
  (`past_days=30`, `forecast_days=7`, `daily=precipitation_sum`, `current=temperature_2m`).
- Temperatura atual nas duas fontes (OpenWeatherMap com `units=metric`). Se a diferença for **> 3 °C**, o município fica **suspeito**.
- Indenização: `acumulado < limite` → `valor_segurado × fator`.
- Alerta: `limite ≤ acumulado ≤ 1,2 × limite` **e** previsão de 7 dias `< 5 mm`.
- Apólice de município **suspeito ou com falha** vai para a **conferência manual**, sem indenização e sem alerta.

## 3. Problema → decisão → por quê

Para cada problema da situação-problema, eu explico abaixo o que decidi e o motivo.

| Problema da situação-problema | O que eu decidi | Por que decidi assim |
|---|---|---|
| **Não termina a tempo** (consultas uma após a outra; meta de 400 municípios) | Criei uma task run por município e por fonte, rodando em paralelo com o `.map()` do Prefect (`ThreadPoolTaskRunner`, `MAX_PARALELO = 10` em `coleta.py`). Cada município é consultado **uma única vez**, mesmo com várias apólices (40 apólices viram 20 consultas por fonte). Para ganhar capacidade, dá para escalar os workers com `--scale prefect-worker=N`. | As chamadas são de rede (I/O), então rodar juntas reduz o tempo total. Quis que o paralelismo viesse do Prefect, e não de threads escritas à mão. O `MAX_PARALELO` evita sobrecarregar as APIs. Para 400 municípios, é preciso olhar o limite de chamadas por minuto do plano da OpenWeatherMap e ajustar esse valor. |
| **Um erro para tudo** | As tasks de captura têm `retries=3` (esperas de 5, 15 e 30 s). Quando as tentativas acabam, a falha do município é **registrada** (`FALHA <município>: <motivo>` no log e no resultado do dia) e a coleta **continua**. Se **mais de 20%** dos municípios falharem, o flow lança erro e termina em `Failed`. | Uma falha pontual (um município, uma instabilidade) não deve derrubar a lista do dia. Já falha em mais de 20% mostra que o problema é geral (API fora do ar, chave inválida), e nesse caso não pode haver pagamento: como o flow termina em `Failed`, a Automation não dispara. |
| **Dados perdidos** (notebook desligado, sem coleta) | O agendamento (`0 6 * * *`, `America/Sao_Paulo`) fica no **server**, que roda em container com o Postgres num volume persistente. Quem executa são workers em containers, que podem ser replicados, dentro de um work pool. | Assim a coleta deixa de depender da máquina de um analista. Se os workers estiverem fora do ar, a run agendada fica registrada como atrasada (`Late`) e roda quando um worker volta. |
| **Pagamento indevido** (estação com defeito registrou 0 mm) | Usei duas fontes independentes (Open-Meteo e OpenWeatherMap). Se as temperaturas diferem mais de 3 °C, o município vira **suspeito**, e suspeito ou com falha vai para a **conferência manual**, sem indenização nem alerta. Também decidi que um dia sem valor de chuva na série **não é tratado como 0 mm**: nesse caso a captura falha. | A conferência entre fontes impede que um dado isolado e errado gere pagamento automático. Se eu tratasse dado ausente como zero, cairia no mesmo erro do 0 mm. |
| **Sem prova** (a empresa não conseguiu mostrar os dados do dia) | O resultado de cada dia é gravado em Blocks `ResultadoDiario` com a data no nome: `coleta-AAAA-MM-DD` (por município: chuva acumulada, previsão, temperaturas das duas fontes, série diária de precipitação, status e erro) e `indenizacao-AAAA-MM-DD` (por apólice: dados usados, decisão, valor e motivo). | Assim fica guardado o dado usado e a decisão de cada apólice, identificados pela data. O Block vive no server (Postgres), então **qualquer worker** consegue ler e gravar, e a coleta e a indenização podem rodar em containers diferentes. Descartei as Variables porque aceitam no máximo 5.000 caracteres. |
| **Chave exposta** (API key no código, circulando por e-mail) | A chave fica num **Secret Block** (`openweather-api-key`), carregado dentro da task na hora da execução, sem passar como parâmetro. Nenhum arquivo do repositório tem a chave. Tratei o erro da API **sem usar o `raise_for_status()`**: a mensagem traz só o código HTTP e o texto da API. Nas falhas de conexão, registro apenas o tipo do erro e uso `raise ... from None`. | O Secret aparece mascarado na UI. A mensagem do `raise_for_status()` e a do `ConnectionError` do `requests` incluem a URL completa, com a chave, e por isso eu não deixo essas mensagens chegarem aos logs. |

Outras decisões que tomei:

- **Disparo da indenização**: usei uma Automation com gatilho *Flow run state = Completed* no flow `coleta-clima`. Se a coleta terminar em `Failed`, nada é disparado.
- **Dado entre os pipelines**: a coleta grava a data de referência na Variable `calango-data-ultima-coleta-ok` **só depois** de gravar o resultado do dia. A indenização lê essa Variable (ou recebe o parâmetro `data_referencia` numa run manual).
- **Código na imagem**: o `Dockerfile.worker` copia `flows/`, `carteira.csv` e `deploy.py` para `/opt/prefect`. O `deploy.py` roda dentro dessa imagem, então o caminho registrado é o mesmo que os workers usam.
- **Credenciais do Postgres**: ficam em `prefect-scheduler/.env`, que está fora do Git (o modelo é o `.env.example`). Elas não são a API key.
