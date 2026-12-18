from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.getOrCreate()

print("--- ETAPA 01: INGESTÃO BRONZE - PROPOSTAS (CSV -> DELTA) ---")

input_csv_path = "/Volumes/catalog_fin/default/fintech/dados_origem.csv"
output_csv_path = "/Volumes/catalog_fin/default/fintech/resultado_processamento/dw_propostas"
bronze_table = "catalog_fin.default.bronze_propostas_agregadas"

try:
    df_bruto = (
        spark.read.option("header", "true")
        .option("inferSchema", "true")
        .csv(input_csv_path)
    )

    df_bruto.createOrReplaceTempView("v_propostas")

    df_final = spark.sql("""
        SELECT
            categoria,
            SUM(valor_proposta) AS total_valor,
            COUNT(*) AS qtd_propostas,
            CURRENT_TIMESTAMP() AS data_processamento
        FROM v_propostas
        WHERE valor_proposta > 0
        GROUP BY categoria
    """)

    if "display" in globals():
        display(df_final)
    else:
        df_final.show(truncate=False)

    # Tabela gerenciada Delta para o pipeline Lakehouse
    df_final.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(bronze_table)

    # Exportação CSV em formato ponto-e-vírgula conforme o script original
    df_final.write.mode("overwrite").option("header", "true").option(
        "delimiter", ";"
    ).csv(output_csv_path)

    print("--- Job finalizado com sucesso! ---")

except Exception as e:
    print(f"Erro no Job: {str(e)}")
    raise
