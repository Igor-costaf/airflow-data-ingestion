# Airflow Data Ingestion - Weather API 🌤️

## 🎯 Objetivo do Projeto
Este projeto utiliza o **Apache Airflow** para automatizar a ingestão de dados climáticos da cidade de **Boston** a partir da API [Visual Crossing](https://www.visualcrossing.com/weather-api/).  
A DAG coleta os dados semanalmente, organiza em pastas e gera arquivos CSV com diferentes visões dos dados.

---

## 🚀 Pré-requisitos

###  Criar conta na Visual Crossing
1. Acesse: [https://www.visualcrossing.com/weather-api/](https://www.visualcrossing.com/weather-api/)  
2. Crie uma conta gratuita.  
3. Copie sua **API Key** (chave de acesso).  
4. Substitua a chave dentro do código da DAG no arquivo `dados_climaticos.py`.  

###  Instalar dependências
No ambiente virtual, instale os pacotes necessários:

```bash
pip install apache-airflow==3.0.4 
pandas 
pendulum
```

---

## ⚙️ Como rodar o Airflow

1. Inicialize o banco de dados do Airflow:
```bash
airflow db init


3. Inicie o **webserver** do Airflow:
```bash
airflow webserver --port 8080
```

4. Inicie o **scheduler**:
```bash
airflow scheduler
```

5. Acesse a interface web em: [http://localhost:8080](http://localhost:8080)

---


## 🔄 Funcionamento da DAG

- **Agendamento:** roda toda segunda-feira (`0 0 * * 1`)
- **Etapas:**
  1. Criação da pasta da semana (`/outputs/semana=YYYY-MM-DD/`)
  2. Coleta dos dados climáticos via API
  3. Geração de três arquivos CSV:
     - `dados_brutos.csv` → todos os dados retornados pela API
     - `temperaturas.csv` → apenas colunas de temperaturas mín., média e máx.
     - `condicoes.csv` → apenas colunas de descrição e ícones

---

## 📊 Exemplos de Arquivos de Saída

### 🔹 temperaturas.csv
```csv
datetime,tempmin,temp,tempmax
2025-08-19,15.2,20.1,25.3
2025-08-20,14.8,19.7,24.9
```

### 🔹 condicoes.csv
```csv
datetime,description,icon
2025-08-19,Partly cloudy,partly-cloudy-day
2025-08-20,Light rain,rain
```

---

## ✅ Conclusão
Este projeto demonstra como utilizar o **Apache Airflow** para automatizar pipelines de dados, desde a coleta em APIs externas até a organização em arquivos prontos para análise.
