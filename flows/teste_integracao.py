import requests
from prefect.blocks.system import Secret


# Município de teste: Uberlândia - MG
LATITUDE = -18.9186
LONGITUDE = -48.2772


def testar_open_meteo():
    print("\n========== OPEN-METEO ==========")

    url = "https://api.open-meteo.com/v1/forecast"

    params = {
        "latitude": LATITUDE,
        "longitude": LONGITUDE,
        "current": "temperature_2m",
        "daily": "precipitation_sum",
        "past_days": 30,
        "forecast_days": 7,
        "timezone": "America/Sao_Paulo",
    }

    try:
        response = requests.get(url, params=params, timeout=30)

        if response.status_code != 200:
            print(f"Erro na Open-Meteo: HTTP {response.status_code}")
            return False

        dados = response.json()

        temperatura = dados["current"]["temperature_2m"]
        chuva = dados["daily"]["precipitation_sum"]

        print(f"Temperatura atual: {temperatura} °C")
        print(f"Quantidade de registros de chuva: {len(chuva)}")
        print(f"Chuva acumulada retornada: {sum(v or 0 for v in chuva[:30]):.2f} mm")
        print(f"Previsão de chuva nos próximos dias: {chuva[-7:]}")

        return True

    except Exception as erro:
        print(f"Falha na Open-Meteo: {type(erro).__name__}")
        return False


def testar_openweathermap():
    print("\n========== OPENWEATHERMAP ==========")

    try:
        api_key = Secret.load("openweathermap-api-key").get()

        url = "https://api.openweathermap.org/data/2.5/weather"

        params = {
            "lat": LATITUDE,
            "lon": LONGITUDE,
            "appid": api_key,
            "units": "metric",
            "lang": "pt_br",
        }

        response = requests.get(url, params=params, timeout=30)

        if response.status_code != 200:
            print(
                "Erro no OpenWeatherMap. "
                f"HTTP {response.status_code}. "
                "Verifique a ativação da chave e os limites da API."
            )
            return False

        dados = response.json()
        temperatura = dados["main"]["temp"]

        print(f"Temperatura atual: {temperatura} °C")
        print("Consulta ao OpenWeatherMap realizada com sucesso!")

        return True

    except Exception as erro:
        print(f"Falha no OpenWeatherMap: {type(erro).__name__}")
        return False


if __name__ == "__main__":
    resultado_meteo = testar_open_meteo()
    resultado_weather = testar_openweathermap()

    print("\n========== RESULTADO FINAL ==========")
    print(f"Open-Meteo: {'OK' if resultado_meteo else 'FALHOU'}")
    print(f"OpenWeatherMap: {'OK' if resultado_weather else 'FALHOU'}")

    if resultado_meteo and resultado_weather:
        print("\nIntegração concluída com sucesso!")
    else:
        print("\nPrecisamos corrigir a integração antes de avançar.")
