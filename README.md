Markdown# Propensão de Crédito — Corban Hitech



Pipeline end-to-end de Engenharia de Dados e Machine Learning construído no \*\*Databricks\*\* utilizando \*\*Arquitetura Medallion (Bronze, Silver e Gold)\*\*, \*\*Delta Lake\*\*, \*\*Unity Catalog\*\* e \*\*MLflow\*\* para prever a propensão de contratação de crédito e priorizar leads comerciais.



\---



\## Objetivo do Projeto



Estruturar uma base analítica governada e escalável para transformar dados brutos de clientes e operações financeiras em escores de propensão de crédito prontos para consumo pelo time comercial e dashboards executivos.



\---



\## Arquitetura da Solução



```text

\[Fontes Brutas] 

&#x20;     │

&#x20;     ▼

01\_ingestion\_bronze.py      ──► Camada Bronze (Dados brutos imutáveis em Delta Lake)

&#x20;     │

&#x20;     ▼

02\_cleansing\_silver.py      ──► Camada Silver (Limpeza, deduplicação e padronização)

&#x20;     │

&#x20;     ▼

03\_feature\_engineering\_gold.py ──► Camada Gold (Features analíticas e regras de negócio)

&#x20;     │

&#x20;     ▼

04\_model\_training\_mlflow.py ──► Treinamento e rastreamento do modelo no MLflow

&#x20;     │

&#x20;     ▼

05\_credit\_scoring\_gold.py   ──► Escoragem batch e entrega da tabela final Gold

Estrutura do ProjetoPlaintextPropensao-de-credito-Corban-Hitech/

├── transformations/                  # Funções e regras modulares de transformação reutilizáveis

├── tests/                            # Testes de qualidade de dados e validação das regras

├── 01\_ingestion\_bronze.py            # Ingestão inicial dos dados brutos para a camada Bronze

├── 02\_cleansing\_silver.py            # Tratamento de nulos, tipagem, deduplicação e qualidade (Silver)

├── 03\_feature\_engineering\_gold.py    # Criação de variáveis (features) de comportamento e perfil de crédito

├── 04\_model\_training\_mlflow.py       # Treinamento, validação e registro de experimentos no MLflow

├── 05\_credit\_scoring\_gold.py         # Aplicação do modelo treinado e geração da tabela Gold escorada

└── README.md                         # Documentação técnica do projeto

Stack TecnológicaPlataforma: Databricks (Lakehouse)Processamento: Apache Spark (PySpark / Spark SQL) e PhotonArmazenamento \& Formato: Delta LakeGovernança \& Catálogo: Unity CatalogCiclo de Vida de ML: MLflow (tracking de métricas, parâmetros e artefatos do modelo)Versionamento: Git / GitHubFluxo de Execução do PipelineIngestão (01\_ingestion\_bronze.py): Carrega os dados originais preservando o histórico bruto e metadados de carga em formato Delta.Saneamento (02\_cleansing\_silver.py): Aplica padronização de schema, tratamento de valores ausentes/inconsistentes e remoção de duplicidades.Engenharia de Atributos (03\_feature\_engineering\_gold.py): Consolida indicadores financeiros, histórico de relacionamento e variáveis preditivas na camada Gold.Treinamento e Governança do Modelo (04\_model\_training\_mlflow.py): Treina o algoritmo de classificação para propensão de crédito e registra métricas e versão no MLflow.Escoragem (05\_credit\_scoring\_gold.py): Gera a probabilidade de propensão e a faixa de priorização comercial para cada cliente na tabela final de consumo.Qualidade, Performance e Boas PráticasSeparação de responsabilidades: Lógica modular isolada em transformations/ e validada em tests/.   Confiabilidade ACID: Uso de Delta Lake garantindo consistência transacional e rastreabilidade entre camadas.Otimização de leitura e escrita: Preparado para partition/data skipping, compactação (OPTIMIZE) e execução vetorizada com Photon.Reprodutibilidade: Rastreamento completo dos experimentos e versões do modelo via MLflow.AutorRenato da Silva Mesquita — Engenheiro de Dados / Arquiteto de Dados

