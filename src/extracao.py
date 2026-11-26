"""Extração das cotações: busca na API, monta o DataFrame e grava o Parquet (camada raw)."""

import logging
from pathlib import Path

import pandas as pd
import requests

logger = logging.getLogger(__name__)

API_URL = "https://economia.awesomeapi.com.br/last/USD-BRL,EUR-BRL,BTC-BRL"
DATA_DIR = Path("/opt/airflow/data")


def extrair_dados_api(url: str) -> dict:
    """Faz a requisição à API e devolve o JSON. Falha se o status não for 2xx."""
    logger.info("Iniciando requisição à API: %s", url)
    resposta = requests.get(url, timeout=10)
    resposta.raise_for_status()
    return resposta.json()


def transformar_em_dataframe(dados_json: dict) -> pd.DataFrame:
    """Transforma o JSON (um item por par de moedas) em uma tabela."""
    return pd.DataFrame(dados_json.values())


def salvar_dados(df: pd.DataFrame, pasta_destino: Path) -> Path:
    """Grava o Parquet da camada raw e devolve o caminho do arquivo."""
    pasta_destino.mkdir(parents=True, exist_ok=True)
    caminho = pasta_destino / "cotacoes.parquet"
    df.to_parquet(caminho, index=False)
    logger.info("Arquivo salvo com sucesso: %s", caminho)
    return caminho


def rodar_pipeline_extracao() -> None:
    """Executa as três etapas em ordem. É o que a DAG chama."""
    dados_json = extrair_dados_api(API_URL)
    df = transformar_em_dataframe(dados_json)
    salvar_dados(df, DATA_DIR)
