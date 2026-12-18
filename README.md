# Análise Preditiva de Propensão à Contratação de Crédito

Pipeline end-to-end de Engenharia de Dados e Machine Learning construído no **Databricks** utilizando **Arquitetura Medallion (Bronze, Silver e Gold)**, **Delta Lake**, **Unity Catalog** e **MLflow** para prever a propensão de contratação de crédito e priorizar leads comerciais.

---

## Objetivo do Projeto

Estruturar uma base analítica governada e escalável para transformar dados brutos de clientes e operações financeiras em escores de propensão de crédito prontos para consumo pelo time comercial e dashboards executivos.

---

## Arquitetura da Solução

```text
[Fontes Brutas]
      │
      ▼
01_ingestion_bronze.py         ──► Camada Bronze (Dados brutos imutáveis em Delta Lake)
      │
      ▼
02_cleansing_silver.py         ──► Camada Silver (Limpeza, deduplicação e padronização)
      │
      ▼
03_feature_engineering_gold.py ──► Camada Gold (Features analíticas e regras de negócio)
      │
      ▼
04_model_training_mlflow.py    ──► Treinamento e rastreamento do modelo no MLflow
      │
      ▼
05_credit_scoring_gold.py      ──► Escoragem batch e entrega da tabela final Gold
```

---

## Estrutura do Projeto

```text
Propensao-de-credito-Corban-Hitech/
├── transformations/                  # Funções e regras modulares de transformação reutilizáveis
├── tests/                            # Testes de qualidade de dados e validação das regras
├── 01_ingestion_bronze.py            # Ingestão inicial dos dados brutos para a camada Bronze
├── 02_cleansing_silver.py            # Tratamento de nulos, tipagem, deduplicação e qualidade (Silver)
├── 03_feature_engineering_gold.py    # Criação de variáveis (features) de comportamento e perfil de crédito
├── 04_model_training_mlflow.py       # Treinamento, validação e registro de experimentos no MLflow
├── 05_credit_scoring_gold.py         # Aplicação do modelo treinado e geração da tabela Gold escorada
└── README.md                         # Documentação técnica do projeto
```

---

## Stack Tecnológica

* **Plataforma:** Databricks (Lakehouse)
* **Processamento:** Apache Spark (PySpark / Spark SQL) e Photon
* **Armazenamento & Formato:** Delta Lake
* **Governança & Catálogo:** Unity Catalog
* **Ciclo de Vida de ML:** MLflow (tracking de métricas, parâmetros e artefatos do modelo)
* **Versionamento:** Git / GitHub

---

## Fluxo de Execução do Pipeline

1. **Ingestão (`01_ingestion_bronze.py`):** Carrega os dados originais preservando o histórico bruto e metadados de carga em formato Delta.
2. **Limpeza e tratamento (`02_cleansing_silver.py`):** Aplica padronização de schema, tratamento de valores ausentes/inconsistentes e remoção de duplicidades.
3. **Engenharia de Atributos (`03_feature_engineering_gold.py`):** Consolida indicadores financeiros, histórico de relacionamento e variáveis preditivas na camada Gold.
4. **Treinamento e Governança do Modelo (`04_model_training_mlflow.py`):** Treina o algoritmo de classificação para propensão de crédito e registra métricas e versão no MLflow.
5. **Pontuação e Priorização (`05_credit_scoring_gold.py`):** Gera a probabilidade de propensão e a faixa de priorização comercial para cada cliente na tabela final de consumo.

---

## Qualidade, Performance e Boas Práticas

* **Separação de responsabilidades:** Lógica modular isolada em `transformations/` e validada em `tests/`.
* **Confiabilidade ACID:** Uso de Delta Lake garantindo consistência transacional e rastreabilidade entre camadas.
* **Otimização de leitura e escrita:** Preparado para *partition/data skipping*, compactação (`OPTIMIZE`) e execução vetorizada com Photon.
* **Reprodutibilidade:** Rastreamento completo dos experimentos e versões do modelo via MLflow.

---

## Autor

**Renato da Silva Mesquita** — Especialista em BI | Engenheiro de Dados | Arquiteto de Dados
