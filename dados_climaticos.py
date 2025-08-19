# ==============================================
# DAG: dados_climaticos
# Autor: Igor
# Objetivo:
#   - Coletar dados climáticos da cidade de Boston
#     usando a API Visual Crossing
#   - Organizar os dados em pastas semanais
#   - Exportar arquivos CSV com dados brutos,
#     temperaturas e condições climáticas
# Frequência:
#   - Toda segunda-feira (cron: 0 0 * * 1)
# ==============================================

from airflow import DAG
import pendulum
from airflow.operators.bash import BashOperator     # Operador para rodar comandos do sistema
from airflow.operators.python import PythonOperator # Operador para rodar funções Python
from airflow.macros import ds_add                   # Macro para manipular datas (adicionar dias)
from os.path import join                            # Para montar URLs de forma segura
import os                                           # Manipulação de diretórios
import pandas as pd                                 # Manipulação e análise de dados

# ----------------------------------------------
# Função Python que fará a ingestão dos dados
# ----------------------------------------------
def ingest_dados(data_interval_end):
    """
    Função responsável por:
      - Montar a URL da API Visual Crossing
      - Baixar os dados climáticos de 7 dias
      - Criar a pasta destino
      - Salvar três arquivos CSV:
          1. dados_brutos.csv → todos os dados
          2. temperaturas.csv → colunas de temperatura
          3. condicoes.csv   → colunas de descrição e ícones
    """

    # Parâmetros fixos da coleta
    city = 'Boston'
    key = ' SUA KEY'  # 🔑 Chave de API (substituir por variável de ambiente em produção)

    # Montagem da URL com intervalo de 7 dias
    URL = join(
        'https://weather.visualcrossing.com/VisualCrossingWebServices/rest/services/timeline/',
        f'{city}/{data_interval_end}/{ds_add(data_interval_end, 7)}?unitGroup=metric&include=days&key={key}&contentType=csv'
    )

    # Lê diretamente os dados da URL em formato CSV
    dados = pd.read_csv(URL)

    # Criação do diretório de saída baseado na semana
    file_path = f'/home/igor/Documents/Airflow/semana={data_interval_end}/'
    os.makedirs(file_path, exist_ok=True)

    # Salvando os arquivos CSV
    dados.to_csv(file_path + 'dados_brutos.csv', index=False)
    dados[['datetime', 'tempmin', 'temp', 'tempmax']].to_csv(file_path + 'temperaturas.csv', index=False)
    dados[['datetime', 'description', 'icon']].to_csv(file_path + 'condicoes.csv', index=False)


# ----------------------------------------------
# Definição da DAG
# ----------------------------------------------
with DAG(
    "dados_climaticos",
    start_date=pendulum.datetime(2024, 8, 22, tz="UTC"),
    schedule='0 0 * * 1',  # Cron: executa toda segunda-feira
    catchup=False
) as dag:

    # ------------------------------------------
    # Tarefa 1: Criar a pasta da semana
    # ------------------------------------------
    tarefa_1 = BashOperator(
        task_id='cria_pasta',
        bash_command='mkdir -p "/home/igor/Documents/Airflow/semana={{ data_interval_end.strftime("%Y-%m-%d") }}"'
    )

    # ------------------------------------------
    # Tarefa 2: Ingestão dos dados climáticos
    # ------------------------------------------
    tarefa_2 = PythonOperator(
        task_id='ingest_dados',
        python_callable=ingest_dados,  # Função que será executada
        op_kwargs={
            # Passa a data final formatada para a função
            'data_interval_end': '{{ data_interval_end.strftime("%Y-%m-%d") }}'
        }
    )

    # Definição da ordem de execução:
    # Primeiro cria a pasta, depois coleta os dados
    tarefa_1 >> tarefa_2