"""
flows/indenizacao.py — Pipeline de INDENIZAÇÃO da Calango Agro.

NINGUÉM chama este flow: uma Automation o dispara quando a coleta termina com
sucesso (Completed) — e somente nesse caso.

Para cada apólice, usando o resultado da coleta do dia:
    - município suspeito ou com falha  -> CONFERÊNCIA MANUAL (sem indenização
                                          e sem alerta);
    - acumulado < limite               -> INDENIZAÇÃO = valor_segurado x fator;
    - limite <= acumulado <= 1,2 x limite e previsão de 7 dias < 5 mm
                                       -> ALERTA;
    - demais casos                     -> sem ação.
A decisão sobre cada apólice é gravada, com a data no nome, para auditoria.
"""

from datetime import datetime
from decimal import Decimal

from prefect import flow, get_run_logger, task
from prefect.variables import Variable

from comum import (
    FUSO,
    VARIAVEL_DATA,
    chave_municipio,
    gravar_resultado,
    ler_carteira,
    ler_resultado,
)

FATOR_ALERTA = Decimal("1.2")  # alerta até 20% acima do limite
PREVISAO_MINIMA_MM = Decimal("5")  # alerta só se a previsão for MENOR que isto


def decidir_apolice(ap: dict, mun: dict | None) -> dict:
    """Aplica as regras a UMA apólice. `mun` é o registro do município na coleta."""
    decisao = {
        "apolice": ap["apolice"],
        "municipio": ap["municipio"],
        "uf": ap["uf"],
        "cultura": ap["cultura"],
        "limite_chuva_mm": float(ap["limite_chuva_mm"]),
        "valor_segurado": float(ap["valor_segurado"]),
        "fator": float(ap["fator"]),
        "chuva_30d_mm": None,
        "previsao_7d_mm": None,
        "decisao": None,
        "indenizacao_rs": 0.0,
        "motivo": None,
    }

    # Município suspeito ou com falha: nem indenização, nem alerta.
    if mun is None:
        decisao.update(decisao="conferencia_manual", motivo="município sem registro na coleta")
        return decisao
    if mun["status"] == "falha":
        decisao.update(decisao="conferencia_manual", motivo=f"falha na coleta: {mun['erro']}")
        return decisao
    if mun["status"] == "suspeito":
        decisao.update(
            decisao="conferencia_manual",
            motivo=(
                f"temperaturas divergentes: Open-Meteo {mun['temp_open_meteo']} °C x "
                f"OpenWeatherMap {mun['temp_openweather']} °C"
            ),
        )
        return decisao

    acumulado = Decimal(str(mun["chuva_30d_mm"]))
    previsao = Decimal(str(mun["previsao_7d_mm"]))
    limite = ap["limite_chuva_mm"]
    decisao["chuva_30d_mm"] = float(acumulado)
    decisao["previsao_7d_mm"] = float(previsao)

    if acumulado < limite:
        valor = (ap["valor_segurado"] * ap["fator"]).quantize(Decimal("0.01"))
        decisao.update(
            decisao="indenizacao",
            indenizacao_rs=float(valor),
            motivo=f"acumulado {acumulado} mm < limite {limite} mm",
        )
    elif acumulado <= limite * FATOR_ALERTA and previsao < PREVISAO_MINIMA_MM:
        decisao.update(
            decisao="alerta",
            motivo=(
                f"acumulado {acumulado} mm entre o limite {limite} mm e "
                f"{limite * FATOR_ALERTA} mm, com previsão de {previsao} mm em 7 dias"
            ),
        )
    else:
        decisao.update(decisao="sem_acao", motivo="gatilho não atingido e sem alerta")
    return decisao


@task
def carregar_coleta(data: str) -> dict:
    """Lê o resultado que a coleta gravou para a data (Block ResultadoDiario do server)."""
    return ler_resultado("coleta", data)


@task
def decidir_carteira(apolices: list[dict], coleta: dict) -> list[dict]:
    municipios = coleta["municipios"]
    return [
        decidir_apolice(ap, municipios.get(chave_municipio(ap["municipio"], ap["uf"])))
        for ap in apolices
    ]


@flow(name="indenizacao-clima")
def indenizacao_clima(data_referencia: str | None = None) -> dict:
    logger = get_run_logger()

    # A data vem da Variable gravada pela coleta (ou do parâmetro, numa run manual).
    data = data_referencia or Variable.get(VARIAVEL_DATA, default=None)
    if not data:
        raise RuntimeError(f"Sem data de referência: a Variable '{VARIAVEL_DATA}' não existe")
    logger.info(f"Indenização da coleta de {data}")

    coleta = carregar_coleta(data)
    decisoes = decidir_carteira(ler_carteira(), coleta)

    indenizacoes = [d for d in decisoes if d["decisao"] == "indenizacao"]
    alertas = [d for d in decisoes if d["decisao"] == "alerta"]
    manuais = [d for d in decisoes if d["decisao"] == "conferencia_manual"]
    total = round(sum(d["indenizacao_rs"] for d in indenizacoes), 2)

    logger.info(f"INDENIZAÇÕES ({len(indenizacoes)}) — total R$ {total:,.2f}")
    for d in indenizacoes:
        logger.info(
            f"  INDENIZAÇÃO {d['apolice']} | {d['municipio']}/{d['uf']} | {d['cultura']} | "
            f"{d['motivo']} | R$ {d['indenizacao_rs']:,.2f}"
        )
    logger.info(f"ALERTAS ({len(alertas)})")
    for d in alertas:
        logger.warning(f"  ALERTA {d['apolice']} | {d['municipio']}/{d['uf']} | {d['cultura']} | {d['motivo']}")
    logger.info(f"CONFERÊNCIA MANUAL ({len(manuais)})")
    for d in manuais:
        logger.warning(f"  CONFERÊNCIA {d['apolice']} | {d['municipio']}/{d['uf']} | {d['motivo']}")
    logger.info(
        f"Resumo: {len(decisoes)} apólices | indenizações: {len(indenizacoes)} | "
        f"alertas: {len(alertas)} | conferência manual: {len(manuais)} | "
        f"sem ação: {len(decisoes) - len(indenizacoes) - len(alertas) - len(manuais)}"
    )

    nome_bloco = gravar_resultado(
        "indenizacao",
        data,
        {
            "data_referencia": data,
            "gerado_em": datetime.now(FUSO).isoformat(),
            "total_indenizacoes_rs": total,
            "apolices": decisoes,
        },
    )
    logger.info(f"Decisões gravadas no Block ResultadoDiario '{nome_bloco}'")
    return {"data_referencia": data, "indenizacoes": len(indenizacoes), "alertas": len(alertas)}


if __name__ == "__main__":
    indenizacao_clima()
