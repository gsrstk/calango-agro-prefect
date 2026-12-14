
import os
import psycopg2


# ============================================================
# CONEXAO COM POSTGRESQL
# ============================================================

def conectar_banco():
    return psycopg2.connect(
        host=os.getenv("DB_HOST", "postgres"),
        port=os.getenv("DB_PORT", "5432"),
        database=os.getenv("DB_NAME", "prefect"),
        user=os.getenv("DB_USER", "prefect"),
        password=os.getenv("DB_PASSWORD", "prefect_dev"),
    )


# ============================================================
# TABELA DE AUDITORIA CLIMATICA
# ============================================================

def criar_tabela_auditoria():

    sql = """
        CREATE TABLE IF NOT EXISTS calango_auditoria_climatica (
            data_referencia DATE NOT NULL,
            municipio VARCHAR(150) NOT NULL,
            uf VARCHAR(2) NOT NULL,
            latitude DOUBLE PRECISION,
            longitude DOUBLE PRECISION,
            chuva_ultimos_30_dias_mm NUMERIC(10,2),
            previsao_proximos_7_dias_mm NUMERIC(10,2),
            temperatura_open_meteo NUMERIC(6,2),
            temperatura_openweathermap NUMERIC(6,2),
            divergencia_temperatura NUMERIC(6,2),
            suspeito BOOLEAN NOT NULL DEFAULT FALSE,
            status VARCHAR(20) NOT NULL,
            erro TEXT,
            atualizado_em TIMESTAMP WITH TIME ZONE
                NOT NULL DEFAULT CURRENT_TIMESTAMP,

            PRIMARY KEY (data_referencia, municipio, uf),

            CONSTRAINT chk_status_clima
                CHECK (status IN ('sucesso', 'falha'))
        );
    """

    conexao = conectar_banco()

    try:
        with conexao:
            with conexao.cursor() as cursor:
                cursor.execute(sql)

        print(
            "Tabela calango_auditoria_climatica "
            "criada/verificada com sucesso!"
        )

    finally:
        conexao.close()


# ============================================================
# PERSISTENCIA DA AUDITORIA CLIMATICA
# ============================================================

def salvar_resultados_auditoria(resultados, falhas):

    sql = """
        INSERT INTO calango_auditoria_climatica (
            data_referencia,
            municipio,
            uf,
            latitude,
            longitude,
            chuva_ultimos_30_dias_mm,
            previsao_proximos_7_dias_mm,
            temperatura_open_meteo,
            temperatura_openweathermap,
            divergencia_temperatura,
            suspeito,
            status,
            erro,
            atualizado_em
        )
        VALUES (
            %(data_referencia)s,
            %(municipio)s,
            %(uf)s,
            %(latitude)s,
            %(longitude)s,
            %(chuva_ultimos_30_dias_mm)s,
            %(previsao_proximos_7_dias_mm)s,
            %(temperatura_open_meteo)s,
            %(temperatura_openweathermap)s,
            %(divergencia_temperatura)s,
            %(suspeito)s,
            %(status)s,
            %(erro)s,
            CURRENT_TIMESTAMP
        )
        ON CONFLICT (data_referencia, municipio, uf)
        DO UPDATE SET
            latitude = EXCLUDED.latitude,
            longitude = EXCLUDED.longitude,
            chuva_ultimos_30_dias_mm = EXCLUDED.chuva_ultimos_30_dias_mm,
            previsao_proximos_7_dias_mm = EXCLUDED.previsao_proximos_7_dias_mm,
            temperatura_open_meteo = EXCLUDED.temperatura_open_meteo,
            temperatura_openweathermap = EXCLUDED.temperatura_openweathermap,
            divergencia_temperatura = EXCLUDED.divergencia_temperatura,
            suspeito = EXCLUDED.suspeito,
            status = EXCLUDED.status,
            erro = EXCLUDED.erro,
            atualizado_em = CURRENT_TIMESTAMP;
    """

    registros = []

    for resultado in resultados:
        registros.append({
            **resultado,
            "erro": None
        })

    for falha in falhas:
        registros.append({
            "data_referencia": falha["data_referencia"],
            "municipio": falha["municipio"],
            "uf": falha["uf"],
            "latitude": falha["latitude"],
            "longitude": falha["longitude"],
            "chuva_ultimos_30_dias_mm": None,
            "previsao_proximos_7_dias_mm": None,
            "temperatura_open_meteo": None,
            "temperatura_openweathermap": None,
            "divergencia_temperatura": None,
            "suspeito": True,
            "status": "falha",
            "erro": falha["erro"]
        })

    if not registros:
        print("Nenhum registro de auditoria para persistir.")
        return

    conexao = conectar_banco()

    try:
        with conexao:
            with conexao.cursor() as cursor:
                cursor.executemany(sql, registros)

        print(
            f"Auditoria persistida: {len(registros)} registros."
        )

    finally:
        conexao.close()


# ============================================================
# TABELA DE RESULTADOS DAS APOLICES
# ============================================================

def criar_tabela_resultados_apolices():

    sql = """
        CREATE TABLE IF NOT EXISTS calango_resultado_apolices (
            data_referencia DATE NOT NULL,
            apolice VARCHAR(100) NOT NULL,
            municipio VARCHAR(150) NOT NULL,
            uf VARCHAR(2) NOT NULL,

            chuva_acumulada_mm NUMERIC(10,2),
            limite_chuva_mm NUMERIC(10,2),
            previsao_chuva_mm NUMERIC(10,2),

            valor_segurado NUMERIC(15,2),
            fator NUMERIC(10,4),
            valor_indenizacao NUMERIC(15,2) NOT NULL DEFAULT 0,

            indenizacao_acionada BOOLEAN NOT NULL DEFAULT FALSE,
            alerta_preventivo BOOLEAN NOT NULL DEFAULT FALSE,
            analise_manual BOOLEAN NOT NULL DEFAULT FALSE,

            motivo TEXT,

            processado_em TIMESTAMP WITH TIME ZONE
                NOT NULL DEFAULT CURRENT_TIMESTAMP,

            PRIMARY KEY (data_referencia, apolice)
        );
    """

    conexao = conectar_banco()

    try:
        with conexao:
            with conexao.cursor() as cursor:
                cursor.execute(sql)

        print(
            "Tabela calango_resultado_apolices "
            "criada/verificada com sucesso!"
        )

    finally:
        conexao.close()



# ============================================================
# CONSULTA DA AUDITORIA CLIMATICA
# ============================================================

def obter_auditoria_por_data(data_referencia):

    sql = """
        SELECT
            data_referencia,
            municipio,
            uf,
            chuva_ultimos_30_dias_mm,
            previsao_proximos_7_dias_mm,
            suspeito,
            status
        FROM calango_auditoria_climatica
        WHERE data_referencia = %s;
    """

    conexao = conectar_banco()

    try:
        with conexao.cursor() as cursor:
            cursor.execute(sql, (data_referencia,))
            colunas = [desc[0] for desc in cursor.description]
            resultados = [
                dict(zip(colunas, linha))
                for linha in cursor.fetchall()
            ]

        return resultados

    finally:
        conexao.close()


# ============================================================
# VERIFICAR SE A APOLICE JA FOI INDENIZADA
# ============================================================


def apolice_ja_indenizada(apolice, data_referencia):
    """
    Verifica se a apólice já recebeu indenização
    em uma data anterior à referência atual.
    """
    sql = """
        SELECT EXISTS (
            SELECT 1
            FROM calango_resultado_apolices
            WHERE apolice = %s
              AND indenizacao_acionada = TRUE
              AND data_referencia < %s
        );
    """

    conexao = conectar_banco()

    try:
        with conexao.cursor() as cursor:
            cursor.execute(sql, (apolice, data_referencia))
            resultado = cursor.fetchone()[0]
            return resultado
    finally:
        conexao.close()


    sql = """
        SELECT EXISTS (
            SELECT 1
            FROM calango_resultado_apolices
            WHERE apolice = %s
              AND indenizacao_acionada = TRUE
        );
    """

    conexao = conectar_banco()

    try:
        with conexao.cursor() as cursor:
            cursor.execute(sql, (str(apolice),))
            return cursor.fetchone()[0]

    finally:
        conexao.close()


# ============================================================
# PERSISTIR RESULTADOS DAS APOLICES
# ============================================================

def salvar_resultados_apolices(registros):

    if not registros:
        print("Nenhum resultado de apolice para persistir.")
        return

    sql = """
        INSERT INTO calango_resultado_apolices (
            data_referencia,
            apolice,
            municipio,
            uf,
            chuva_acumulada_mm,
            limite_chuva_mm,
            previsao_chuva_mm,
            valor_segurado,
            fator,
            valor_indenizacao,
            indenizacao_acionada,
            alerta_preventivo,
            analise_manual,
            motivo,
            processado_em
        )
        VALUES (
            %(data_referencia)s,
            %(apolice)s,
            %(municipio)s,
            %(uf)s,
            %(chuva_acumulada_mm)s,
            %(limite_chuva_mm)s,
            %(previsao_chuva_mm)s,
            %(valor_segurado)s,
            %(fator)s,
            %(valor_indenizacao)s,
            %(indenizacao_acionada)s,
            %(alerta_preventivo)s,
            %(analise_manual)s,
            %(motivo)s,
            CURRENT_TIMESTAMP
        )
        ON CONFLICT (data_referencia, apolice)
        DO UPDATE SET
            municipio = EXCLUDED.municipio,
            uf = EXCLUDED.uf,
            chuva_acumulada_mm = EXCLUDED.chuva_acumulada_mm,
            limite_chuva_mm = EXCLUDED.limite_chuva_mm,
            previsao_chuva_mm = EXCLUDED.previsao_chuva_mm,
            valor_segurado = EXCLUDED.valor_segurado,
            fator = EXCLUDED.fator,
            valor_indenizacao = EXCLUDED.valor_indenizacao,
            indenizacao_acionada = EXCLUDED.indenizacao_acionada,
            alerta_preventivo = EXCLUDED.alerta_preventivo,
            analise_manual = EXCLUDED.analise_manual,
            motivo = EXCLUDED.motivo,
            processado_em = CURRENT_TIMESTAMP;
    """

    conexao = conectar_banco()

    try:
        with conexao:
            with conexao.cursor() as cursor:
                cursor.executemany(sql, registros)

        print(
            f"Resultados das apolices persistidos: {len(registros)} registros."
        )

    finally:
        conexao.close()


# ============================================================
# EXECUCAO DIRETA DO ARQUIVO
# ============================================================

if __name__ == "__main__":

    print("Iniciando verificacao das tabelas Calango Agro...")

    criar_tabela_auditoria()
    criar_tabela_resultados_apolices()

    print("Verificacao concluida com sucesso!")
