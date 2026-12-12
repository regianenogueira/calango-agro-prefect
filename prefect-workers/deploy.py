"""
deploy.py — registra os dois deployments no work pool "calango-agro".

Roda DENTRO da imagem do worker (o código dos flows está na imagem):

    docker compose -f docker-compose.worker.yml run --rm prefect-worker python deploy.py

    coleta-clima       agendado: todo dia às 06:00, fuso America/Sao_Paulo
    indenizacao-clima  SEM agendamento: é disparado por uma Automation
"""

from pathlib import Path

from prefect import flow
from prefect.schedules import Cron

POOL = "calango-agro"
CODIGO = str(Path(__file__).parent)  # /opt/prefect, dentro da imagem

if __name__ == "__main__":
    # Pipeline de coleta — 06:00 com o timezone ancorado em America/Sao_Paulo.
    flow.from_source(
        source=CODIGO,
        entrypoint="flows/coleta.py:coleta_clima",
    ).deploy(
        name="coleta-diaria",
        work_pool_name=POOL,
        schedule=Cron("0 6 * * *", timezone="America/Sao_Paulo"),
        tags=["calango-agro"],
    )

    # Pipeline de indenização — sem agendamento próprio.
    flow.from_source(
        source=CODIGO,
        entrypoint="flows/indenizacao.py:indenizacao_clima",
    ).deploy(
        name="indenizacao",
        work_pool_name=POOL,
        tags=["calango-agro"],
    )

    print("Deployments 'coleta-clima/coleta-diaria' e 'indenizacao-clima/indenizacao' registrados.")
    print("Veja na UI: http://localhost:4200/deployments")
