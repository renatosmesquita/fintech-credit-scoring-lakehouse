
df_scored = df_features.withColumn(
    "probabilidade_default",
    predict_udf(
        F.struct(
            F.col("idade"),
            F.col("renda_tratada"),
            F.col("media_atraso_ultimas_propostas"),
            F.col("total_credito_ativo"),
            F.col("comprometimento_renda"),
        )
    ),
)