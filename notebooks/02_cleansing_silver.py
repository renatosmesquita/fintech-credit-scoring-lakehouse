from pyspark.sql import functions as F
from pyspark.sql.window import Window

print("--- ETAPA 02: LIMPEZA E PADRONIZAÇÃO (CAMADA SILVER) ---")

# Garantir existência do schema no Unity Catalog
spark.sql("CREATE SCHEMA IF NOT EXISTS catalog_fin.fintech_db")

# ==========================================
# PARTE A: SILVER - INDICADORES MACROECONÔMICOS (BCB)
# ==========================================
df_bronze_macro = spark.read.table("default.bronze_macro_indicators")

window_macro = Window.partitionBy("data_referencia").orderBy(F.col("ingestion_timestamp").desc())

df_silver_macro = (
    df_bronze_macro
    # Converte 'dd/MM/yyyy' da API do BCB para Date e valor string para Double
    .withColumn("data_referencia_dt", F.to_date(F.col("data_referencia"), "dd/MM/yyyy"))
    .withColumn("taxa_inadimplencia_mercado", F.col("taxa_inadimplencia_mercado").cast("double"))
    .filter(F.col("data_referencia_dt").isNotNull() & F.col("taxa_inadimplencia_mercado").isNotNull())
    # Deduplicação mantendo a ingestão mais recente por data de referência
    .withColumn("rn", F.row_number().over(window_macro))
    .filter(F.col("rn") == 1)
    .drop("rn", "data_referencia")
    .withColumnRenamed("data_referencia_dt", "data_referencia")
    .withColumn("silver_processed_at", F.current_timestamp())
)

silver_macro_table = "catalog_fin.fintech_db.silver_macro_indicators"
df_silver_macro.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(silver_macro_table)
print(f"Tabela Silver Macro gravada em: {silver_macro_table}")

# ==========================================
# PARTE B: SILVER - PROPOSTAS E CLIENTES
# ==========================================
input_csv_path = "/Volumes/catalog_fin/default/fintech/dados_origem.csv"
df_raw_propostas = (
    spark.read.option("header", "true")
    .option("inferSchema", "true")
    .csv(input_csv_path)
)

# Padronização de tipos, tratamento de outliers e regras de qualidade (Data Quality)
df_silver_propostas = (
    df_raw_propostas
    .dropDuplicates()
    .withColumn("idade_tratada", F.when((F.col("idade") < 18) | (F.col("idade") > 100), F.lit(None)).otherwise(F.col("idade").cast("int")))
    .withColumn("renda_tratada", F.when(F.col("renda") <= 0, F.lit(None)).otherwise(F.col("renda").cast("double")))
    .withColumn("valor_proposta", F.col("valor_proposta").cast("double"))
    .withColumn("dias_atraso", F.coalesce(F.col("dias_atraso").cast("int"), F.lit(0)))
    .withColumn("credito_ativo", F.coalesce(F.col("credito_ativo").cast("double"), F.lit(0.0)))
    .withColumn("data_proposta", F.to_date(F.col("data_proposta")))
    .filter(F.col("cliente_id").isNotNull() & F.col("valor_proposta") > 0)
    .withColumn("silver_processed_at", F.current_timestamp())
)

# Imputação simples pela mediana de idade/renda para registros válidos sem esses campos
mediana_idade = df_silver_propostas.approxQuantile("idade_tratada", [0.5], 0.01)[0]
mediana_renda = df_silver_propostas.approxQuantile("renda_tratada", [0.5], 0.01)[0]

df_silver_propostas = (
    df_silver_propostas
    .withColumn("idade", F.coalesce(F.col("idade_tratada"), F.lit(int(mediana_idade))))
    .withColumn("renda_tratada", F.coalesce(F.col("renda_tratada"), F.lit(float(mediana_renda))))
    .drop("idade_tratada")
)

silver_propostas_table = "catalog_fin.fintech_db.silver_credit_proposals"
df_silver_propostas.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(silver_propostas_table)
print(f"Tabela Silver Propostas gravada em: {silver_propostas_table}")
