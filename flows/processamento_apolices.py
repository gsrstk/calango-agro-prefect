import os
import pandas as pd

from prefect import flow, task, get_run_logger

from persistencia import (
    obter_auditoria_por_data,
    apolice_ja_indenizada,
    salvar_resultados_apolices,
)


CARTEIRA_PATH = "data/carteira.csv"


@task
def carregar_carteira():
    """Carrega as apólices cadastradas na carteira."""
    if not os.path.exists(CARTEIRA_PATH):
        raise FileNotFoundError(
            f"Arquivo da carteira não encontrado: {CARTEIRA_PATH}"
        )

    return pd.read_csv(CARTEIRA_PATH)


@task
def processar_apolice(apolice, dados_climaticos, data_referencia):
    """Aplica as regras de indenização, alerta e análise manual."""

    municipio = apolice["municipio"]
    uf = apolice["uf"]
    numero_apolice = apolice["apolice"]

    valor_segurado = float(apolice["valor_segurado"])
    fator = float(apolice["fator"])
    limite_chuva = float(apolice["limite_chuva_mm"])

    resultado = {
        "data_referencia": data_referencia,
        "apolice": numero_apolice,
        "municipio": municipio,
        "uf": uf,
        "chuva_acumulada_mm": None,
        "limite_chuva_mm": limite_chuva,
        "previsao_chuva_mm": None,
        "valor_segurado": valor_segurado,
        "fator": fator,
        "valor_indenizacao": 0,
        "indenizacao_acionada": False,
        "alerta_preventivo": False,
        "analise_manual": False,
        "motivo": None,
    }

    clima = dados_climaticos.get((municipio, uf))

    # Município sem coleta válida ou com divergência suspeita.
    if clima is None:
        resultado["analise_manual"] = True
        resultado["motivo"] = "Dados climaticos nao encontrados."
        return resultado

    if clima["status"] != "sucesso":
        resultado["analise_manual"] = True
        resultado["motivo"] = "Falha na coleta climatica."
        return resultado

    if clima["suspeito"]:
        resultado["analise_manual"] = True
        resultado["motivo"] = "Divergencia suspeita entre fontes de temperatura."
        return resultado

    chuva_acumulada = float(clima["chuva_ultimos_30_dias_mm"])
    previsao_chuva = float(clima["previsao_proximos_7_dias_mm"])

    resultado["chuva_acumulada_mm"] = chuva_acumulada
    resultado["previsao_chuva_mm"] = previsao_chuva

    # Verifica indenizações realizadas em datas anteriores.
    if apolice_ja_indenizada(numero_apolice, data_referencia):
        resultado["motivo"] = "Indenizacao ja acionada anteriormente."
        return resultado

    # Regra 1: indenização por chuva abaixo do limite contratado.
    if chuva_acumulada < limite_chuva:
        resultado["indenizacao_acionada"] = True
        resultado["valor_indenizacao"] = round(
            valor_segurado * fator, 2
        )
        resultado["motivo"] = "Chuva acumulada abaixo do limite contratado."

    # Regra 2: alerta preventivo.
    elif (
        chuva_acumulada <= limite_chuva * 1.2
        and previsao_chuva < 5
    ):
        resultado["alerta_preventivo"] = True
        resultado["motivo"] = "Risco preventivo identificado."

    else:
        resultado["motivo"] = "Nenhuma regra de acionamento atendida."

    return resultado


@flow(name="calango-processamento-apolices")
def processar_apolices(data_referencia: str):
    """
    Processa as apólices utilizando os dados climáticos
    persistidos para a data de referência.
    """

    logger = get_run_logger()

    logger.info(
        f"Iniciando processamento das apolices para {data_referencia}"
    )

    carteira = carregar_carteira()

    auditoria = obter_auditoria_por_data(data_referencia)

    dados_climaticos = {
        (registro["municipio"], registro["uf"]): registro
        for registro in auditoria
    }

    logger.info(
        f"Apólices encontradas: {len(carteira)}"
    )

    logger.info(
        f"Municípios com registros climaticos: {len(dados_climaticos)}"
    )

    resultados = []

    for _, linha in carteira.iterrows():
        resultado = processar_apolice(
            linha.to_dict(),
            dados_climaticos,
            data_referencia,
        )
        resultados.append(resultado)

    salvar_resultados_apolices(resultados)

    total_indenizacoes = sum(
        1 for r in resultados if r["indenizacao_acionada"]
    )

    total_alertas = sum(
        1 for r in resultados if r["alerta_preventivo"]
    )

    total_manual = sum(
        1 for r in resultados if r["analise_manual"]
    )

    logger.info(f"Total de apolices processadas: {len(resultados)}")
    logger.info(f"Indenizacoes acionadas: {total_indenizacoes}")
    logger.info(f"Alertas preventivos: {total_alertas}")
    logger.info(f"Apólices para analise manual: {total_manual}")

    return {
        "data_referencia": data_referencia,
        "total_apolices": len(resultados),
        "indenizacoes": total_indenizacoes,
        "alertas": total_alertas,
        "analise_manual": total_manual,
    }


if __name__ == "__main__":
    from datetime import date

    processar_apolices(data_referencia=date.today().isoformat())
