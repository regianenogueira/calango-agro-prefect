"""
flows/coleta.py — Pipeline de COLETA climática da Calango Agro.

Para cada município da carteira (consultado uma única vez):
    Open-Meteo      chuva dos 30 dias anteriores a hoje, chuva prevista de hoje
                    até +6 dias (7 dias no total) e temperatura atual
    OpenWeatherMap  temperatura atual (a API key vem do Secret Block)

Regras:
    - as capturas rodam em paralelo (.map() do Prefect) e têm retries;
    - município com temperaturas das duas fontes diferindo mais de 3 °C = SUSPEITO;
    - município que falha não derruba a coleta: a falha é registrada e o flow segue;
    - se MAIS de 20% dos municípios falharem, a coleta termina em FALHA
      (e, por isso, a Automation não dispara a indenização);
    - o resultado do dia é gravado, com a data no nome, para auditoria.
"""

from datetime import datetime
from functools import lru_cache

import requests
from prefect import flow, get_run_logger, task
from prefect.blocks.system import Secret
from prefect.task_runners import ThreadPoolTaskRunner
from prefect.variables import Variable

from comum import (
    FUSO,
    VARIAVEL_DATA,
    gravar_resultado,
    hoje_sp,
    ler_carteira,
    municipios_da_carteira,
)

URL_OPEN_METEO = "https://api.open-meteo.com/v1/forecast"
URL_OPENWEATHER = "https://api.openweathermap.org/data/2.5/weather"

SECRET_OPENWEATHER = "openweather-api-key"  # nome do Secret Block criado na UI

DIAS_PASSADOS = 30
DIAS_PREVISAO = 7  # hoje + 6 dias
LIMITE_DIFERENCA_TEMP_C = 3.0  # diferença MAIOR que isso = suspeito
LIMITE_FALHAS = 0.20  # MAIS que isso de municípios com falha = coleta falha
MAX_PARALELO = 10  # tasks de captura simultâneas

# Novas tentativas automáticas das tasks de captura.
RETRIES = {"retries": 3, "retry_delay_seconds": [5, 15, 30]}


@lru_cache(maxsize=1)
def _chave_openweather() -> str:
    """Carrega a API key do Secret Block (uma vez por run). Ela nunca é
    escrita no código, passada como parâmetro de task nem impressa em log."""
    return Secret.load(SECRET_OPENWEATHER).get()


def _mensagem_da_api(resp: requests.Response, chave: str = "") -> str:
    try:
        texto = str(resp.json().get("message", resp.reason))
    except ValueError:
        texto = str(resp.reason)
    return texto.replace(chave, "***") if chave else texto


@task(task_run_name="open-meteo-{municipio[nome]}", **RETRIES)
def capturar_open_meteo(municipio: dict) -> dict:
    """Chuva acumulada (30 dias antes de hoje), chuva prevista (hoje + 6 dias)
    e temperatura atual de UM município, na Open-Meteo (sem chave)."""
    try:
        resp = requests.get(
            URL_OPEN_METEO,
            params={
                "latitude": municipio["latitude"],
                "longitude": municipio["longitude"],
                "past_days": DIAS_PASSADOS,
                "forecast_days": DIAS_PREVISAO,
                "daily": "precipitation_sum",
                "current": "temperature_2m",
                "timezone": "America/Sao_Paulo",
            },
            timeout=15,
        )
    except requests.RequestException as erro:
        # Só o tipo do erro: a mensagem do requests traz a URL completa.
        raise RuntimeError(f"Open-Meteo: falha de conexão ({type(erro).__name__})") from None
    if not resp.ok:
        raise RuntimeError(f"Open-Meteo respondeu {resp.status_code}: {_mensagem_da_api(resp)}")

    dados = resp.json()
    datas = dados["daily"]["time"]
    chuva = dados["daily"]["precipitation_sum"]
    hoje = dados["current"]["time"][:10]

    passado = [mm for d, mm in zip(datas, chuva) if d < hoje]
    previsto = [mm for d, mm in zip(datas, chuva) if d >= hoje]
    # Um dia sem valor NÃO é tratado como 0 mm: seria o mesmo erro da estação
    # com defeito. Série incompleta = falha do município (cai nos retries).
    if (
        len(passado) != DIAS_PASSADOS
        or len(previsto) != DIAS_PREVISAO
        or any(mm is None for mm in chuva)
    ):
        raise ValueError("Open-Meteo: série de precipitação incompleta")

    return {
        "chuva_30d_mm": round(sum(passado), 1),
        "previsao_7d_mm": round(sum(previsto), 1),
        "temp_open_meteo": float(dados["current"]["temperature_2m"]),
        "chuva_diaria": {"datas": datas, "mm": chuva},
    }


@task(task_run_name="openweather-{municipio[nome]}", **RETRIES)
def capturar_openweather(municipio: dict) -> dict:
    """Temperatura atual (°C) de UM município, no OpenWeatherMap."""
    chave = _chave_openweather()
    try:
        resp = requests.get(
            URL_OPENWEATHER,
            params={
                "lat": municipio["latitude"],
                "lon": municipio["longitude"],
                "units": "metric",
                "appid": chave,
            },
            timeout=15,
        )
    except requests.RequestException as erro:
        # Só o tipo do erro: a mensagem do requests traz a URL com a chave.
        raise RuntimeError(f"OpenWeatherMap: falha de conexão ({type(erro).__name__})") from None
    if not resp.ok:
        # Sem resp.raise_for_status(): a mensagem dele inclui a URL, com a chave.
        raise RuntimeError(
            f"OpenWeatherMap respondeu {resp.status_code}: {_mensagem_da_api(resp, chave)}"
        )
    return {"temp_openweather": float(resp.json()["main"]["temp"])}


@flow(
    name="coleta-clima",
    task_runner=ThreadPoolTaskRunner(max_workers=MAX_PARALELO),
)
def coleta_clima() -> dict:
    logger = get_run_logger()
    data = hoje_sp()

    municipios = municipios_da_carteira(ler_carteira())
    total = len(municipios)
    logger.info(f"Coleta de {data}: {total} municípios (cada um consultado uma única vez)")

    # Paralelização feita pelo Prefect: uma task run por município e por fonte.
    # .map() não espera: devolve futures e as duas fontes seguem juntas.
    futuros_om = capturar_open_meteo.map(municipios)
    futuros_ow = capturar_openweather.map(municipios)

    registros: dict[str, dict] = {}
    for mun, fut_om, fut_ow in zip(municipios, futuros_om, futuros_ow):
        # raise_on_failure=False: a falha de um município vira um valor e a
        # execução continua, em vez de interromper o flow inteiro.
        res_om = fut_om.result(raise_on_failure=False)
        res_ow = fut_ow.result(raise_on_failure=False)

        erros = [
            texto if texto.startswith(fonte) else f"{fonte}: {texto}"
            for fonte, res in (("Open-Meteo", res_om), ("OpenWeatherMap", res_ow))
            if isinstance(res, BaseException)
            for texto in [str(res)]
        ]
        base = {"municipio": mun["nome"], "uf": mun["uf"],
                "latitude": mun["latitude"], "longitude": mun["longitude"]}

        if erros:
            registros[mun["chave"]] = {**base, "status": "falha", "erro": " | ".join(erros)}
            logger.error(f"FALHA {mun['chave']}: {' | '.join(erros)}")
            continue

        diferenca = round(abs(res_om["temp_open_meteo"] - res_ow["temp_openweather"]), 1)
        suspeito = diferenca > LIMITE_DIFERENCA_TEMP_C
        registros[mun["chave"]] = {
            **base,
            "status": "suspeito" if suspeito else "ok",
            **res_om,
            **res_ow,
            "diferenca_temp_c": diferenca,
        }
        if suspeito:
            logger.warning(
                f"SUSPEITO {mun['chave']}: Open-Meteo {res_om['temp_open_meteo']} °C x "
                f"OpenWeatherMap {res_ow['temp_openweather']} °C (diferença {diferenca} °C)"
            )

    falhas = [k for k, r in registros.items() if r["status"] == "falha"]
    suspeitos = [k for k, r in registros.items() if r["status"] == "suspeito"]
    logger.info(
        f"Resumo: {total} municípios | ok: {total - len(falhas) - len(suspeitos)} | "
        f"suspeitos: {len(suspeitos)} | com falha: {len(falhas)}"
    )
    logger.info(f"Municípios suspeitos ({len(suspeitos)}): {', '.join(suspeitos) or 'nenhum'}")
    logger.info(f"Municípios com falha ({len(falhas)}): {', '.join(falhas) or 'nenhum'}")

    # Falha em mais de 20% = problema não pontual (API fora do ar, chave
    # inválida...). O flow termina em Failed e a Automation NÃO dispara.
    if len(falhas) / total > LIMITE_FALHAS:
        raise RuntimeError(
            f"Coleta reprovada: {len(falhas)} de {total} municípios falharam "
            f"({len(falhas) / total:.0%}, limite {LIMITE_FALHAS:.0%})"
        )

    # Resultado do dia, identificado pela data, para auditoria.
    nome_bloco = gravar_resultado(
        "coleta",
        data,
        {
            "data_referencia": data,
            "gerado_em": datetime.now(FUSO).isoformat(),
            "limite_diferenca_temp_c": LIMITE_DIFERENCA_TEMP_C,
            "total_municipios": total,
            "municipios": registros,
        },
    )
    logger.info(f"Resultado gravado no Block ResultadoDiario '{nome_bloco}'")

    # Dado pequeno que o pipeline de indenização usa: a data de referência.
    Variable.set(VARIAVEL_DATA, data, overwrite=True)
    logger.info(f"Variable '{VARIAVEL_DATA}' = {data}")

    return {"data_referencia": data, "falhas": len(falhas), "suspeitos": len(suspeitos)}


if __name__ == "__main__":
    coleta_clima()
