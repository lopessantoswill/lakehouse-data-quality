# Databricks notebook source
# MAGIC %sql
# MAGIC DESCRIBE DETAIL cvm.bronze_inf_diario

# COMMAND ----------

from pyspark.sql import functions as F

bronze = (spark.table("cvm.bronze_inf_diario")
    # unifica os dois layouts: no antigo, as colunas se chamavam TP_FUNDO e CNPJ_FUNDO
    .withColumn("CNPJ_FUNDO_CLASSE", F.coalesce("CNPJ_FUNDO_CLASSE", "CNPJ_FUNDO"))
    .withColumn("TP_FUNDO_CLASSE", F.coalesce("TP_FUNDO_CLASSE", "TP_FUNDO")))

def repeticoes(df, chave):
    # quantas combinações da chave aparecem mais de uma vez?
    return df.groupBy(chave).count().filter(F.col("count") > 1).count()

print("CNPJ + data:            ", repeticoes(bronze, ["CNPJ_FUNDO_CLASSE", "DT_COMPTC"]))
print("CNPJ + subclasse + data:", repeticoes(bronze, ["CNPJ_FUNDO_CLASSE", "ID_SUBCLASSE", "DT_COMPTC"]))

# COMMAND ----------

chave = ["CNPJ_FUNDO_CLASSE", "ID_SUBCLASSE", "DT_COMPTC"]

silver = (bronze
    .select(
        "TP_FUNDO_CLASSE",
        "CNPJ_FUNDO_CLASSE",
        "ID_SUBCLASSE",
        F.to_date("DT_COMPTC").alias("DT_COMPTC"),
        F.col("VL_TOTAL").cast("decimal(22,2)").alias("VL_TOTAL"),
        F.col("VL_QUOTA").cast("decimal(27,12)").alias("VL_QUOTA"),
        F.col("VL_PATRIM_LIQ").cast("decimal(22,2)").alias("VL_PATRIM_LIQ"),
        F.col("CAPTC_DIA").cast("decimal(22,2)").alias("CAPTC_DIA"),
        F.col("RESG_DIA").cast("decimal(22,2)").alias("RESG_DIA"),
        F.col("NR_COTST").cast("int").alias("NR_COTST"),
        "_source_file",
        "_ingested_at")
    .dropDuplicates(chave))

silver.printSchema()

# COMMAND ----------

colunas_tipadas = ["DT_COMPTC", "VL_TOTAL", "VL_QUOTA", "CNPJ_FUNDO_CLASSE", "TP_FUNDO_CLASSE","VL_PATRIM_LIQ",
                   "CAPTC_DIA", "RESG_DIA", "NR_COTST"]

# monta a condição "coluna 1 é null OU coluna 2 é null OU ..."
algum_null = F.lit(False)
for c in colunas_tipadas:
    algum_null = algum_null | F.col(c).isNull()

print("Linhas com algum null depois do cast:", silver.filter(algum_null).count())

# COMMAND ----------

silver.write.mode("overwrite").saveAsTable("cvm.silver_inf_diario")

spark.table("cvm.silver_inf_diario").count()

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY cvm.silver_inf_diario

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   (SELECT COUNT(*) FROM cvm.silver_inf_diario VERSION AS OF 0) AS versao_0,
# MAGIC   (SELECT COUNT(*) FROM cvm.silver_inf_diario)                 AS versao_atual

# COMMAND ----------

from pyspark.sql import functions as F

silver = spark.table("cvm.silver_inf_diario")

cota_zero = silver.filter(F.col("VL_QUOTA") == 0)
print(cota_zero.count())

(cota_zero
   .select("CNPJ_FUNDO_CLASSE", "DT_COMPTC", "VL_QUOTA", "_source_file", "_ingested_at")
   .show(3, truncate=False))

# COMMAND ----------

(silver
   .orderBy(F.desc("VL_TOTAL"))
   .select("CNPJ_FUNDO_CLASSE", "DT_COMPTC", "VL_TOTAL", "VL_PATRIM_LIQ", "NR_COTST")
   .show(3, truncate=False))

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY cvm.silver_inf_diario

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   (SELECT COUNT(*) FROM cvm.silver_inf_diario VERSION AS OF 0) AS versao_0,
# MAGIC   (SELECT COUNT(*) FROM cvm.silver_inf_diario)                 AS versao_atual

# COMMAND ----------

from pyspark.sql import functions as F

silver = spark.table("cvm.silver_inf_diario")

cota_zero = silver.filter(F.col("VL_QUOTA") == 0)
print(cota_zero.count())

(cota_zero
   .select("CNPJ_FUNDO_CLASSE", "DT_COMPTC", "VL_QUOTA", "_source_file", "_ingested_at")
   .show(3, truncate=False))

# COMMAND ----------

(silver
   .orderBy(F.desc("VL_TOTAL"))
   .select("CNPJ_FUNDO_CLASSE", "DT_COMPTC", "VL_TOTAL", "VL_PATRIM_LIQ", "NR_COTST")
   .show(3, truncate=False))