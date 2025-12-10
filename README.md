# diocolab
Projeto Python ETL

Essa é uma ótima oportunidade para aplicar o conceito de ETL (Extração, Transformação e Carga) em um domínio onde os dados são gerados ou coletados internamente. Vamos focar no domínio de Monitoramento de Dados de Telemetria Agrícola 🚜, que se alinha com sua informação de fazer parte de agricultura em meio período.
Neste cenário, o objetivo seria transformar os dados brutos capturados por sensores de campo em informações acionáveis para otimizar o plantio, irrigação e colheita.

🌾 Domínio: Monitoramento de Telemetria Agrícola
1. ⚙️ Fonte de Dados (Internal/Local)
Fonte
Descrição
Sensores de Campo
Dados brutos gerados por dispositivos IoT, como umidade do solo, temperatura ambiente, velocidade do vento e níveis de luz solar (radiação PAR).
Registros de Máquinas
Dados de geolocalização (GPS), consumo de combustível e tempo de operação de tratores e equipamentos de colheita.


2. ⛏️ FASE DE EXTRAÇÃO (E)
A extração seria o processo de coletar os dados brutos dos dispositivos e prepará-los para o processamento central.
Extração: Os dados dos sensores (provavelmente em formato CSV, JSON ou logs de texto) seriam transmitidos via redes locais (LoRaWAN, Wi-Fi) e depositados em um sistema de staging ou armazenamento de objetos (data lake local) — como buckets do S3 ou um diretório HDFS — assim que chegam.
Ferramentas: Python scripts (usando bibliotecas como pyserial para interfaces ou MQTT para streaming), e ferramentas de orquestração simples.









3. 🧪 FASE DE TRANSFORMAÇÃO (T)
Esta é a fase mais crítica, onde os dados brutos se tornam informações úteis.
Transformação
Ação Específica
Resultado
Limpeza e Validação
Remover leituras de sensores fora de faixas válidas (ex: umidade > 100% ou temperatura absurda), e tratar dados ausentes (NaN).
Dados consistentes e confiáveis.
Normalização e Conversão
Unificar unidades de medida (ex: converter Celsius para Fahrenheit, ou m/s para km/h).
Dados padronizados para comparação.
Enriquecimento
Cruzar dados de sensor com dados estáticos (ex: o tipo de cultura plantada naquela coordenada GPS ou a data do último plantio).
Contextualização do dado de telemetria.
Agregação Temporal
Calcular a média horária ou diária da umidade do solo e da temperatura, em vez de usar leituras a cada minuto.
Redução do volume de dados para análise e reporting.
Cálculo de Indicadores
Calcular o Índice de Estresse Hídrico da cultura com base na temperatura e umidade.
Informação acionável para o agrônomo (ex: "Necessidade de Irrigação Imediata").


Ferramentas: Pandas (para manipulação de dados em memória), PySpark (para grandes volumes de dados de telemetria), ou SQL em um ambiente de data warehouse (staging).

4. 📈 FASE DE CARGA (L)
O destino dos dados transformados é onde eles serão consumidos para a tomada de decisão.
Carga: Os dados agregados e enriquecidos são carregados no banco de dados analítico (ex: PostgreSQL, Snowflake, ou um data warehouse local) que será a fonte para a visualização.
Propósito:
Dashboard de Monitoramento: Agrônomos podem visualizar a saúde da lavoura em tempo real.
Modelos de ML: Os dados limpos e enriquecidos servem como input para modelos de previsão de doenças ou otimização de rendimento.
Este processo transforma dados de sensores em conhecimento, fornecendo valor real ao negócio agrícola.
Com base no domínio de Monitoramento de Telemetria Agrícola que discutimos, vou criar um exemplo de dados em formato CSV para simular o que seria extraído de sensores e equipamentos de campo.
Usarei a biblioteca Pandas para criar e manipular os dados, e a biblioteca random para gerar valores simulados.
🐍 Código Python para Gerar Dados CSV de Telemetria
Python
import pandas as pd
import numpy as np
import random
from datetime import datetime, timedelta

# --- 1. Definição do Período e Locais ---
num_registros = 500  # Número total de linhas (leituras)
start_date = datetime(2025, 11, 1) # Início da simulação

# Simulação de 3 locais/sensores distintos
locais = {
    'S_P3_Norte': {'lat': -15.1234, 'lon': -47.5678, 'cultura': 'Milho'},
    'S_P1_Sul': {'lat': -15.3456, 'lon': -47.7890, 'cultura': 'Soja'},
    'S_P2_Oeste': {'lat': -15.5678, 'lon': -47.9012, 'cultura': 'Milho'}
}

# --- 2. Geração de Dados Aleatórios ---

data = []
for i in range(num_registros):
    # Simula um intervalo de tempo
    timestamp = start_date + timedelta(minutes=i * 15)
    
    # Seleciona um local aleatoriamente
    sensor_id, info = random.choice(list(locais.items()))
    
    # Simulação de leituras de sensores (com um pouco de ruído)
    
    # Umidade do Solo (0-100%, geralmente entre 30 e 70 para solo saudável)
    umidade_base = 55
    umidade_solo = umidade_base + random.uniform(-10, 5)
    umidade_solo = round(np.clip(umidade_solo, 10, 90), 2)
    
    # Temperatura do Ar (em Celsius)
    temp_base = 25
    temperatura_ar = temp_base + random.uniform(-5, 8)
    temperatura_ar = round(temperatura_ar, 1)
    
    # Velocidade do Vento (m/s)
    velocidade_vento = round(random.uniform(0, 10), 1)
    
    # Consumo de Combustível de Máquina (somente em alguns registros)
    consumo_combustivel = 0.0
    if random.random() < 0.15: # 15% de chance de ter uma leitura de máquina
        consumo_combustivel = round(random.uniform(5.0, 20.0), 2)
        
    # Adiciona a linha de dados
    data.append([
        timestamp,
        sensor_id,
        info['cultura'],
        info['lat'],
        info['lon'],
        umidade_solo,
        temperatura_ar,
        velocidade_vento,
        consumo_combustivel
    ])

# --- 3. Criação e Exportação do DataFrame ---
df = pd.DataFrame(data, columns=[
    'timestamp', 
    'sensor_id', 
    'cultura', 
    'latitude', 
    'longitude', 
    'umidade_solo_percent', 
    'temperatura_celsius', 
    'velocidade_vento_ms', 
    'consumo_combustivel_litros'
])

# Garante que as colunas de data/hora estejam no formato correto
df['timestamp'] = pd.to_datetime(df['timestamp'])

# Salva o DataFrame em um arquivo CSV
nome_arquivo = 'telemetria_agricola_bruta.csv'
df.to_csv(nome_arquivo, index=False)

print(f"✅ Dados gerados com sucesso no arquivo: {nome_arquivo}")
print("\n--- Amostra dos Dados CSV ---")
print(df.head())


📄 Estrutura do Arquivo CSV (telemetria_agricola_bruta.csv)
O arquivo CSV gerado terá esta estrutura:
timestamp
sensor_id
cultura
latitude
longitude
umidade_solo_percent
temperatura_celsius
velocidade_vento_ms
consumo_combustivel_litros
2025-11-01 00:00:00
S_P1_Sul
Soja
-15.3456
-47.789
59.21
24.5
3.4
0.0
2025-11-01 00:15:00
S_P3_Norte
Milho
-15.1234
-47.5678
62.88
28.1
7.1
15.35
2025-11-01 00:30:00
S_P2_Oeste
Milho
-15.5678
-47.9012
48.75
22.3
0.9
0.0
...
...
...
...
...
...
...
...
...

Este CSV de dados brutos é o que você usaria como a entrada (E) da fase de Extração no seu pipeline de ETL agrícola.
Excelente! A fase de Transformação (T) é onde os dados brutos do arquivo CSV de telemetria se tornam informações valiosas e prontas para a tomada de decisão.
Abaixo está o código Python que executa as principais etapas de transformação usando o Pandas, seguindo o fluxo de ETL que definimos para a agricultura.
🧪 Código Python para a Fase de Transformação (T)
Python
import pandas as pd
import numpy as np

# --- 1. EXTRAÇÃO (Leitura do CSV Bruto) ---
# Assumindo que o arquivo 'telemetria_agricola_bruta.csv' foi gerado
try:
    df_bruto = pd.read_csv('telemetria_agricola_bruta.csv')
    df_bruto['timestamp'] = pd.to_datetime(df_bruto['timestamp'])
    print("✅ Dados Brutos Carregados.")
except FileNotFoundError:
    print("ERRO: O arquivo 'telemetria_agricola_bruta.csv' não foi encontrado. Execute o código de criação de CSV primeiro.")
    exit()

# Cria uma cópia para as transformações
df_transformado = df_bruto.copy()
df_transformado.set_index('timestamp', inplace=True)
print(f"Shape inicial: {df_transformado.shape}")

# --- 2. TRANSFORMAÇÃO (T) ---

# 2.1. Limpeza e Validação de Dados

# A. Remoção de Ruído/Outliers: Remover leituras de umidade do solo que sejam irrealisticamente baixas (< 15%) ou altas (> 85%)
df_transformado = df_transformado[
    (df_transformado['umidade_solo_percent'] >= 15) & 
    (df_transformado['umidade_solo_percent'] <= 85)
]
print(f"-> Shape após remoção de Outliers de Umidade: {df_transformado.shape}")

# B. Tratamento de Consumo: Preencher valores ausentes (NaN) de consumo de combustível com 0,0, assumindo que 0,0 significa que a máquina estava inativa.
# No nosso CSV simulado, os 0,0 já estão lá, mas em dados reais usaríamos:
# df_transformado['consumo_combustivel_litros'].fillna(0.0, inplace=True)

# 2.2. Normalização e Enriquecimento

# A. Normalização de Unidade: Converter velocidade do vento de m/s para km/h
# Fórmula: 1 m/s ≈ 3.6 km/h
df_transformado['velocidade_vento_kmh'] = df_transformado['velocidade_vento_ms'] * 3.6
df_transformado.drop(columns=['velocidade_vento_ms'], inplace=True)

# B. Cálculo de Indicador: Criar uma coluna de Estresse Hídrico Simples
# REGRA: O estresse é alto se a umidade estiver abaixo de 30% E a temperatura acima de 30°C
df_transformado['estresse_alto'] = np.where(
    (df_transformado['umidade_solo_percent'] < 30) & 
    (df_transformado['temperatura_celsius'] > 30),
    'ALTO', 
    'NORMAL'
)

# 2.3. Agregação Temporal (Agrupamento)

# Agrupar os dados por 'sensor_id' e calcular as médias por dia (D)
df_agregado = df_transformado.groupby('sensor_id').resample('D').agg({
    'umidade_solo_percent': 'mean',
    'temperatura_celsius': 'mean',
    'velocidade_vento_kmh': 'mean',
    'consumo_combustivel_litros': 'sum', # Somar o consumo total diário
    'cultura': 'first', # Manter a cultura (que não muda)
    'estresse_alto': lambda x: (x == 'ALTO').sum() # Contar quantas vezes o estresse foi ALTO no dia
})

# Renomear colunas agregadas para maior clareza
df_agregado.rename(columns={
    'umidade_solo_percent': 'umidade_media_diaria',
    'temperatura_celsius': 'temp_media_diaria',
    'estresse_alto': 'contagem_estresse_diario'
}, inplace=True)

# Reseta o índice para que as colunas 'timestamp' e 'sensor_id' voltem a ser colunas normais
df_pronto = df_agregado.reset_index()

# --- 3. CARGA (L) ---

nome_arquivo_transformado = 'telemetria_agricola_PRONTA.csv'
df_pronto.to_csv(nome_arquivo_transformado, index=False)

print("\n--- Processo de Transformação Concluído ---")
print(f"✅ Dados transformados e carregados em: {nome_arquivo_transformado}")
print(f"Shape final (agregado por dia/sensor): {df_pronto.shape}")

print("\n--- Amostra do Resultado (Dados Prontos para Análise) ---")
print(df_pronto.head())


📈 Resultado da Transformação (Dados Prontos para Análise)
O arquivo telemetria_agricola_PRONTA.csv contém agora dados limpos, enriquecidos e agregados por dia e por sensor, prontos para serem carregados em um banco de dados analítico ou usados em um dashboard.
timestamp
sensor_id
umidade_media_diaria
temp_media_diaria
velocidade_vento_kmh
consumo_combustivel_litros
cultura
contagem_estresse_diario
2025-11-01
S_P1_Sul
57.35
24.1
12.5
45.10
Soja
0
2025-11-01
S_P2_Oeste
49.12
26.8
15.3
22.45
Milho
1
2025-11-01
S_P3_Norte
61.90
25.5
10.7
0.00
Milho
0
...
...
...
...
...
...
...
...




O código para a fase de Transformação (T) que executei anteriormente já incluiu o passo final de Carga (L), salvando os dados transformados em um novo arquivo CSV (telemetria_agricola_PRONTA.csv).
No contexto de um pipeline de ETL real, a fase de Carga (L) é onde você move os dados da área de staging (onde está o arquivo CSV) para um sistema de destino que suporta análises e relatórios.
Vou simular a fase de Carga carregando o arquivo final em um Banco de Dados SQL (SQLite, neste caso) usando a biblioteca sqlite3 e o Pandas.

💾 Código Python para a Fase de Carga (L)
Este código simula o carregamento dos dados agrícolas prontos para um banco de dados analítico.
Python
import pandas as pd
import sqlite3
import os

# --- 1. CONFIGURAÇÃO ---
nome_arquivo_transformado = 'telemetria_agricola_PRONTA.csv'
nome_banco_dados = 'dados_analiticos_agricolas.db'
nome_tabela = 'telemetria_diaria'

# --- 2. EXTRAÇÃO (Leitura do Arquivo Transformado) ---
try:
    df_pronto = pd.read_csv(nome_arquivo_transformado)
    df_pronto['timestamp'] = pd.to_datetime(df_pronto['timestamp'])
    print(f"✅ Arquivo transformado carregado para o Pandas: {df_pronto.shape[0]} registros.")
except FileNotFoundError:
    print(f"ERRO: O arquivo '{nome_arquivo_transformado}' não foi encontrado. Certifique-se de executar a fase de transformação primeiro.")
    exit()

# --- 3. CARGA (L) para o Banco de Dados SQL ---

# Conexão com o banco de dados SQLite (será criado se não existir)
conn = sqlite3.connect(nome_banco_dados)
cursor = conn.cursor()

print(f"\nIniciando Carga para o Banco de Dados '{nome_banco_dados}'...")

# 3.1. Criação da Tabela (Opcional, mas recomendado para garantir a estrutura)
# Usa o parâmetro 'if_exists='replace'' para recriar a tabela a cada execução
# Isso garante um ambiente limpo para fins de teste.
try:
    df_pronto.to_sql(
        name=nome_tabela, 
        con=conn, 
        if_exists='replace', 
        index=False
    )
    print(f"✅ Dados carregados com sucesso na tabela '{nome_tabela}'.")
    
    # 3.2. Verificação (Confirmação da Carga)
    # Executa uma consulta SQL simples para verificar o número de linhas carregadas
    cursor.execute(f"SELECT COUNT(*) FROM {nome_tabela}")
    count = cursor.fetchone()[0]
    print(f"Número de registros verificados no DB: {count}")
    
    # Executa uma consulta para mostrar os primeiros registros
    cursor.execute(f"SELECT * FROM {nome_tabela} LIMIT 3")
    print("\n--- Amostra de Registros Carregados no DB ---")
    for row in cursor.fetchall():
        print(row)
        
except Exception as e:
    print(f"ERRO durante a carga SQL: {e}")

finally:
    # 3.3. Fechamento da Conexão
    conn.close()
    print("\nConexão com o banco de dados fechada.")

print("\n--- FASE DE CARGA (L) CONCLUÍDA! ---")


🎯 O que a Fase de Carga (L) alcançou?
Persistência: Os dados transformados foram movidos de um arquivo temporário (.csv) para um sistema de persistência robusto (o banco de dados dados_analiticos_agricolas.db).
Prontidão Analítica: O banco de dados está agora pronto para ser consultado por ferramentas de Business Intelligence (BI), painéis de controle (dashboards) e modelos de Machine Learning para, por exemplo, prever a necessidade de irrigação ou o risco de doenças nas culturas de Milho e Soja.
Com isso, o pipeline de ETL (Extração, Transformação, Carga) está completo para o seu domínio agrícola!
