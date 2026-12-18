from pyspark.sql import functions as F
from pyspark.sql.window import Window

print("--- ETAPA 03: ENGENHARIA DE FEATURES (CAMADA GOLD) ---")

df_propostas = spark.read.table("catalog_fin.fintech_db.silver_credit_proposals")
df_macro = spark.read.table("catalog_fin.fintech_db.silver_macro_indicators")

# Pega o indicador macroeconômico mais recente do BCB para contexto de risco de mercado
ultimo_macro = (
    df_macro.orderBy(F.col("data_referencia").desc())
    .select("taxa_inadimplencia_mercado")
    .first()
)
taxa_inadimplencia_bcb = float(ultimo_macro["taxa_inadimplencia_mercado"]) if ultimo_macro else 0.0

# Janela histórica por cliente ordenada pela data da proposta
window_cliente = Window.partitionBy("cliente_id").orderBy(F.col("data_proposta").asc())
window_ultimas_3 = window_cliente.rowsBetween(-3, -1)

df_features = (
    df_propostas
    # Média de atraso nas últimas 3 propostas anteriores do cliente
    .withColumn(
        "media_atraso_ultimas_propostas",
        F.coalesce(F.avg("dias_atraso").over(window_ultimas_3), F.lit(0.0))
    )
    # Total de crédito ativo acumulado
    .withColumn(
        "total_credito_ativo",
        F.coalesce(F.col("credito_ativo"), F.lit(0.0))
    )
    # Comprometimento de renda: parcela/exposição em relação à renda mensal tratada
    .withColumn(
        "comprometimento_renda",
        F.round((F.col("valor_proposta") + F.col("total_credito_ativo")) / F.col("renda_tratada"), 4)
    )
    # Contexto macroeconômico (BCB Série 21082)
    .withColumn("taxa_inadimplencia_mercado_bcb", F.lit(taxa_inadimplencia_bcb))
    # Target histórico (1 = default/atraso > 60 dias, 0 = adimplente) para treino supervisionado
    .withColumn("target_default", F.when(F.col("dias_atraso") > 60, 1).otherwise(0))
    .withColumn("feature_timestamp", F.current_timestamp())
    .select(
        "proposta_id",
        "cliente_id",
        "categoria",
        "idade",
        "renda_tratada",
        "media_atraso_ultimas_propostas",
        "total_credito_ativo",
        "comprometimento_renda",
        "taxa_inadimplencia_mercado_bcb",
        "target_default",
        "feature_timestamp"
    )
)

gold_features_table = "catalog_fin.fintech_db.gold_credit_features"
df_features.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(gold_features_table)

print(f"Feature Store Gold gerada com sucesso em: {gold_features_table}")
