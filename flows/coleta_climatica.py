
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import pandas as pd
import requests

from prefect import flow, task, get_run_logger
from prefect.blocks.system import Secret
from prefect.events import emit_event

from persistencia import salvar_resultados_auditoria


TIMEZONE = "America/Sao_Paulo"
CARTEIRA_PATH = "data/carteira.csv"

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
OPEN_WEATHER_URL = "https://api.openweathermap.org/data/2.5/weather"


@task(
    name="Coletar dados climaticos do municipio",
    retries=2,
    retry_delay_seconds=10,
)
def coletar_municipio(municipio: dict, data_referencia: str) -> dict:
    """
    Consulta as duas fontes meteorológicas para um município.
    O Prefect fará até duas novas tentativas em caso de falha.
    """

    nome = municipio["municipio"]
    uf = municipio["uf"]
    latitude = float(municipio["latitude"])
    longitude = float(municipio["longitude"])

    hoje = date.fromisoformat(data_referencia)

    # Consulta Open-Meteo
    try:
        response = requests.get(
            OPEN_METEO_URL,
            params={
                "latitude": latitude,
                "longitude": longitude,
                "current": "temperature_2m",
                "daily": "precipitation_sum",
                "past_days": 30,
                "forecast_days": 8,
                "timezone": TIMEZONE,
            },
            timeout=30,
        )

        if response.status_code != 200:
            raise RuntimeError(
                f"Open-Meteo retornou HTTP {response.status_code}"
            )

        dados_meteo = response.json()

        temperatura_meteo = dados_meteo["current"]["temperature_2m"]

        datas = dados_meteo["daily"]["time"]
        precipitacoes = dados_meteo["daily"]["precipitation_sum"]

        historico = []
        previsao = []

        inicio_historico = hoje - timedelta(days=30)
        fim_previsao = hoje + timedelta(days=7)

        for data_str, chuva in zip(datas, precipitacoes):
            data_consulta = date.fromisoformat(data_str)
            valor_chuva = chuva or 0

            if inicio_historico <= data_consulta < hoje:
                historico.append(valor_chuva)

            elif hoje < data_consulta <= fim_previsao:
                previsao.append(valor_chuva)

        if len(historico) != 30 or len(previsao) != 7:
            raise RuntimeError(
                "Open-Meteo retornou quantidade inesperada de dias"
            )

        chuva_30_dias = sum(historico)
        chuva_7_dias = sum(previsao)

    except requests.RequestException:
        raise RuntimeError(
            "Falha de comunicação com Open-Meteo"
        ) from None
    except (KeyError, ValueError, TypeError):
        raise RuntimeError(
            "Resposta inválida da Open-Meteo"
        ) from None

    # Consulta OpenWeatherMap
    try:
        api_key = Secret.load("openweathermap-api-key").get()

        if not api_key:
            raise RuntimeError("Secret Block sem chave configurada")

        response = requests.get(
            OPEN_WEATHER_URL,
            params={
                "lat": latitude,
                "lon": longitude,
                "appid": api_key,
                "units": "metric",
                "lang": "pt_br",
            },
            timeout=30,
        )

        if response.status_code != 200:
            raise RuntimeError(
                f"OpenWeatherMap retornou HTTP {response.status_code}"
            )

        dados_weather = response.json()
        temperatura_weather = dados_weather["main"]["temp"]

    except requests.RequestException:
        raise RuntimeError(
            "Falha de comunicação com OpenWeatherMap"
        ) from None
    except (KeyError, ValueError, TypeError):
        raise RuntimeError(
            "Resposta inválida do OpenWeatherMap"
        ) from None

    # Identificação de divergência entre as temperaturas
    divergencia = abs(
        temperatura_meteo - temperatura_weather
    )

    suspeito = divergencia > 3

    resultado = {
        "municipio": nome,
        "uf": uf,
        "latitude": latitude,
        "longitude": longitude,
        "data_referencia": hoje.isoformat(),
        "chuva_ultimos_30_dias_mm": round(chuva_30_dias, 2),
        "previsao_proximos_7_dias_mm": round(chuva_7_dias, 2),
        "temperatura_open_meteo": round(temperatura_meteo, 2),
        "temperatura_openweathermap": round(temperatura_weather, 2),
        "divergencia_temperatura": round(divergencia, 2),
        "suspeito": suspeito,
        "status": "sucesso",
    }

    return resultado


@flow(name="calango-coleta-climatica")
def coleta_climatica():

    logger = get_run_logger()

    data_referencia = datetime.now(
        ZoneInfo(TIMEZONE)
    ).date().isoformat()

    logger.info("Iniciando coleta climática da Calango Agro.")

    # Leitura da carteira
    carteira = pd.read_csv(CARTEIRA_PATH)

    # Uma única consulta por município/UF
    municipios = (
        carteira.groupby(["municipio", "uf"], as_index=False)
        [["latitude", "longitude"]]
        .first()
        .to_dict(orient="records")
    )

    total_municipios = len(municipios)

    logger.info(
        f"Total de municípios únicos para consulta: {total_municipios}"
    )

    # Submissão paralela das tarefas pelo Prefect
    tarefas = [
        coletar_municipio.submit(municipio, data_referencia)
        for municipio in municipios
    ]

    resultados = []
    falhas = []

    # Recuperação dos resultados
    for municipio, tarefa in zip(municipios, tarefas):
        try:
            resultado = tarefa.result()
            resultados.append(resultado)

            logger.info(
                f"Coleta concluída: {municipio['municipio']}/{municipio['uf']} "
                f"| Chuva 30 dias: {resultado['chuva_ultimos_30_dias_mm']} mm "
                f"| Previsão 7 dias: {resultado['previsao_proximos_7_dias_mm']} mm "
                f"| Suspeito: {resultado['suspeito']}"
            )

        except Exception as erro:
            identificacao = (
                f"{municipio['municipio']}/{municipio['uf']}"
            )

            falhas.append({
                "data_referencia": data_referencia,
                "municipio": municipio["municipio"],
                "uf": municipio["uf"],
                "latitude": float(municipio["latitude"]),
                "longitude": float(municipio["longitude"]),
                "erro": type(erro).__name__,
            })

            logger.error(
                f"Falha na coleta do município: {identificacao} "
                f"| Erro: {type(erro).__name__}"
            )

    # Cálculo do percentual de falhas
    total_falhas = len(falhas)

    percentual_falhas = (
        total_falhas / total_municipios * 100
        if total_municipios else 0
    )

    logger.info("========== RESUMO DA COLETA ==========")
    logger.info(f"Municípios consultados: {total_municipios}")
    logger.info(f"Coletas concluídas: {len(resultados)}")
    logger.info(f"Falhas: {total_falhas}")
    logger.info(f"Percentual de falhas: {percentual_falhas:.2f}%")

    logger.info(
        f"Municípios suspeitos: "
        f"{sum(1 for r in resultados if r['suspeito'])}"
    )

    if falhas:
        logger.warning(f"Municípios com falha: {falhas}")

    # Persistência dos resultados para auditoria
    logger.info("Persistindo resultados no PostgreSQL...")

    salvar_resultados_auditoria(
        resultados=resultados,
        falhas=falhas,
    )

    logger.info("Auditoria persistida com sucesso.")

    # Mais de 20% de falhas reprova a coleta
    if percentual_falhas > 20:
        raise RuntimeError(
            f"Coleta reprovada: {percentual_falhas:.2f}% "
            "dos municípios apresentaram falhas."
        )

    logger.info("Coleta climática concluída com sucesso.")

    # Emite o evento somente após a coleta ser aprovada
    emit_event(
        event="calango.coleta.concluida",
        resource={
            "prefect.resource.id": "calango.agro.coleta",
            "prefect.resource.name": "calango-coleta-climatica",
        },
        payload={
            "data_referencia": data_referencia,
        },
    )

    logger.info(
        "Evento de conclusão da coleta enviado ao Prefect."
    )

    return {
        "data_referencia": data_referencia,
        "total_municipios": total_municipios,
        "total_sucesso": len(resultados),
        "total_falhas": total_falhas,
        "percentual_falhas": round(percentual_falhas, 2),
    }


if __name__ == "__main__":
    coleta_climatica()
