"""
flows/comum.py — funções usadas pelos dois pipelines (coleta e indenização).

Aqui ficam: a leitura da carteira, a data de referência e a gravação do
resultado de cada dia.

ONDE O RESULTADO DO DIA FICA GRAVADO
    Em Blocks do tipo ResultadoDiario (definido abaixo), guardados no server do
    Prefect (Postgres), um por dia e por pipeline, com a data no nome:
        coleta-AAAA-MM-DD         dados coletados por município
        indenizacao-AAAA-MM-DD    decisão sobre cada apólice
    Como o Block vive no server (e não no disco de um container), qualquer
    worker lê e grava o mesmo resultado: coleta e indenização podem rodar em
    containers diferentes.
"""

import csv
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

from prefect.blocks.core import Block

FUSO = ZoneInfo("America/Sao_Paulo")

# carteira.csv está uma pasta acima de flows/ (dentro da imagem: /opt/prefect).
CARTEIRA = Path(__file__).resolve().parent.parent / "carteira.csv"

# Variable do Prefect com a data da última coleta que terminou com sucesso.
# É o único dado que trafega entre os dois pipelines (poucos caracteres).
VARIAVEL_DATA = "calango-data-ultima-coleta-ok"


def hoje_sp() -> str:
    """Data de hoje no fuso America/Sao_Paulo, no formato AAAA-MM-DD."""
    return datetime.now(FUSO).date().isoformat()


def chave_municipio(municipio: str, uf: str) -> str:
    return f"{municipio}/{uf}"


def ler_carteira() -> list[dict]:
    """Lê o carteira.csv. Cada linha é uma apólice."""
    with open(CARTEIRA, encoding="utf-8", newline="") as arquivo:
        return [
            {
                "apolice": linha["apolice"],
                "municipio": linha["municipio"],
                "uf": linha["uf"],
                "latitude": float(linha["latitude"]),
                "longitude": float(linha["longitude"]),
                "cultura": linha["cultura"],
                "limite_chuva_mm": Decimal(linha["limite_chuva_mm"]),
                "valor_segurado": Decimal(linha["valor_segurado"]),
                "fator": Decimal(linha["fator"]),
            }
            for linha in csv.DictReader(arquivo)
        ]


def municipios_da_carteira(apolices: list[dict]) -> list[dict]:
    """Um item por município, mesmo que ele tenha várias apólices:
    cada município é consultado uma única vez."""
    unicos: dict[str, dict] = {}
    for ap in apolices:
        chave = chave_municipio(ap["municipio"], ap["uf"])
        unicos.setdefault(
            chave,
            {
                "chave": chave,
                "nome": ap["municipio"],
                "uf": ap["uf"],
                "latitude": ap["latitude"],
                "longitude": ap["longitude"],
            },
        )
    return list(unicos.values())


class ResultadoDiario(Block):
    """Block que guarda o resultado de um dia (coleta ou indenização).

    O tipo é registrado no server na primeira gravação. O campo `dados` fica
    visível na página do Block, na UI."""

    _block_type_name = "Resultado Diario"

    dados: dict


def nome_do_bloco(prefixo: str, data: str) -> str:
    return f"{prefixo}-{data}"


def gravar_resultado(prefixo: str, data: str, conteudo: dict) -> str:
    """Grava (ou regrava, se o pipeline rodar de novo no mesmo dia) o resultado."""
    nome = nome_do_bloco(prefixo, data)
    ResultadoDiario(dados=conteudo).save(nome, overwrite=True)
    return nome


def ler_resultado(prefixo: str, data: str) -> dict:
    return ResultadoDiario.load(nome_do_bloco(prefixo, data)).dados
