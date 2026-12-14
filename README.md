# Calango Agro — Monitoramento Climático e Seguro Paramétrico

## 1. Sobre o projeto

O Calango Agro é uma solução de monitoramento climático e processamento de seguros paramétricos agrícolas, desenvolvida utilizando **Prefect 3.7.6**, Docker e PostgreSQL.

O projeto realiza consultas meteorológicas em diferentes fontes, identifica possíveis divergências entre os dados climáticos e processa automaticamente as regras de indenização e alertas preventivos das apólices cadastradas.

A solução utiliza fluxos independentes, comunicação por eventos e persistência dos resultados para garantir rastreabilidade e auditoria.

## 2. Tecnologias utilizadas

- Python 3.12
- Prefect 3.7.6
- Docker e Docker Compose
- PostgreSQL 16
- Pandas
- Requests
- Open-Meteo API
- OpenWeatherMap API

## 3. Arquitetura da solução

O projeto possui dois fluxos principais:

### Fluxo 1 — Coleta climática

Arquivo: `flows/coleta_climatica.py`

Responsável por:

- Ler os municípios cadastrados na carteira de apólices.
- Identificar municípios únicos por município e UF.
- Consultar os dados climáticos da Open-Meteo.
- Consultar a temperatura atual na OpenWeatherMap.
- Obter o acumulado de chuva dos últimos 30 dias.
- Obter a previsão de chuva dos próximos 7 dias.
- Comparar as temperaturas das duas fontes.
- Identificar municípios suspeitos quando a divergência for superior a 3 °C.
- Persistir os resultados para auditoria.
- Registrar individualmente as falhas de consulta.

As consultas são executadas paralelamente utilizando `.submit()` do Prefect.

As tarefas possuem duas tentativas adicionais em caso de falha.

Quando mais de 20% dos municípios apresentam falhas, o fluxo é reprovado.

### Fluxo 2 — Processamento das apólices

Arquivo: `flows/processamento_apolices.py`

É acionado automaticamente após a conclusão bem-sucedida da coleta climática.

Responsável por:

- Consultar os resultados climáticos persistidos.
- Avaliar as regras de cada apólice.
- Calcular possíveis indenizações.
- Identificar situações que exigem análise manual.
- Gerar alertas preventivos.
- Persistir os resultados financeiros e operacionais.

## 4. Regras de negócio

### Identificação de municípios suspeitos

Um município é classificado como suspeito quando a diferença entre as temperaturas informadas pelas duas fontes meteorológicas é superior a 3 °C.

Esses municípios são encaminhados para análise manual.

### Cálculo de indenização

Quando o acumulado de chuva dos últimos 30 dias é inferior ao limite contratado:

`Valor da indenização = Valor segurado × Fator`

### Alerta preventivo

Um alerta é gerado quando todas as condições abaixo são atendidas:

- A apólice ainda não foi indenizada.
- A chuva acumulada está entre o limite contratado e 120% desse limite.
- A previsão de chuva para os próximos 7 dias é inferior a 5 mm.

### Análise manual

Apólices vinculadas a municípios suspeitos ou com falha na coleta são encaminhadas para análise manual.

Nesses casos, não ocorre pagamento de indenização nem geração de alerta preventivo.

## 5. Persistência e auditoria

Os resultados são armazenados no PostgreSQL.

Tabelas principais:

- `calango_auditoria_climatica`: armazena os resultados da coleta por município e data de referência.
- `calango_resultado_apolices`: armazena os resultados do processamento das apólices.

A persistência utiliza operações de atualização em caso de conflito, evitando duplicidade de registros para a mesma data e identificação.

Isso permite consultar e auditar os resultados independentemente do container ou worker responsável pela execução.

## 6. Comunicação entre os fluxos

Os fluxos são independentes e não realizam chamadas diretas entre si.

Após a coleta ser concluída, os resultados são persistidos e o fluxo verifica o percentual de falhas.

Somente quando a coleta é aprovada, o evento abaixo é emitido:

`calango.coleta.concluida`

O evento utiliza o recurso:

`calango.agro.coleta`

O deployment de processamento está configurado para escutar esse evento e receber a data de referência como parâmetro.

Assim, falhas superiores a 20% impedem a emissão do evento e, consequentemente, o disparo automático do processamento.

## 7. Agendamento

O fluxo de coleta possui agendamento diário:

- Frequência: diariamente.
- Horário: 06:00.
- Fuso horário: America/Sao_Paulo.

O fluxo de processamento não possui agendamento próprio, pois é iniciado automaticamente pelo evento de conclusão da coleta.

## 8. Segurança

A chave de integração com a OpenWeatherMap é armazenada em um Secret Block do Prefect.

Nome do bloco:

`openweathermap-api-key`

A chave não deve ser armazenada diretamente no código-fonte, nos arquivos de configuração versionados ou nos logs.

As credenciais locais do PostgreSQL devem ser utilizadas apenas no ambiente de desenvolvimento e não devem ser compartilhadas em repositórios públicos.

## 9. Estrutura do projeto

```text
Atividade03/
│
├── config/
│
├── data/
│   └── carteira.csv
│
├── evidencias/
│
├── flows/
│   ├── coleta_climatica.py
│   ├── processamento_apolices.py
│   ├── persistencia.py
│   └── teste_integracao.py
│
├── scripts/
│
├── .dockerignore
├── .gitignore
├── Dockerfile
├── docker-compose.yml
├── prefect.yaml
├── requirements.txt
└── README.md
```

## 10. Como executar o projeto

### Pré-requisitos

- Docker Desktop instalado e em execução.
- Docker Compose disponível.
- Arquivo `carteira.csv` configurado.
- Secret Block `openweathermap-api-key` criado no Prefect.

### Iniciar os serviços

Na raiz do projeto, execute:

```bash
docker compose up -d --build
```

Verifique os containers:

```bash
docker compose ps
```

### Acessar o Prefect

A interface web estará disponível em:

http://localhost:4200

### Configurar o Work Pool

O Work Pool utilizado pelo projeto é:

`calango-pool`

Tipo: Process.

O worker deve estar ativo e conectado ao pool.

### Criar os deployments

Com os serviços ativos e o arquivo `prefect.yaml` disponível no container:

```bash
docker compose exec prefect-worker prefect deploy --all
```

### Consultar os deployments

```bash
docker compose exec prefect-worker prefect deployment ls
```

### Consultar os logs

```bash
docker compose logs -f prefect-worker
```

## 11. Resultados de validação

Na execução de validação realizada em 14/12/2026, foram obtidos os seguintes resultados:

### Coleta climática

| Indicador | Resultado |
|---|---:|
| Municípios consultados | 20 |
| Coletas concluídas | 20 |
| Falhas | 0 |
| Municípios suspeitos | 5 |

### Processamento das apólices

| Indicador | Resultado |
|---|---:|
| Apólices processadas | 40 |
| Indenizações acionadas | 6 |
| Alertas preventivos | 0 |
| Análises manuais | 10 |
| Valor total indenizado | R$ 176.000,00 |

Os resultados foram persistidos no PostgreSQL e conferidos por consultas SQL.

## 12. Evidências

A pasta `evidencias/` deve conter os registros visuais da execução e da infraestrutura, incluindo:

- Serviços Docker em execução.
- Work Pool e worker ativos.
- Secret Block com a chave mascarada.
- Agendamento diário configurado.
- Execução paralela da coleta.
- Identificação de municípios suspeitos.
- Automação entre os deployments.
- Resultados do processamento das apólices.
- Consultas de auditoria no PostgreSQL.

## 13. Objetivo acadêmico

O projeto demonstra a aplicação prática de orquestração de workflows com Prefect, execução paralela de tarefas, integração com APIs externas, tratamento de falhas, comunicação orientada a eventos, persistência de dados e processamento automatizado de regras de negócio.

A arquitetura foi desenvolvida para garantir independência entre os fluxos, rastreabilidade das execuções e confiabilidade no processamento dos seguros paramétricos.