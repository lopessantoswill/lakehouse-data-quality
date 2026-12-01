# Databricks notebook source
# MAGIC %md
# MAGIC Passo 1 · Quantas partições tem a sua bronze?

# COMMAND ----------

from pyspark.sql import functions as F

bronze = spark.table("cvm.bronze_inf_diario")

(bronze
   .withColumn("particao", F.spark_partition_id())   # em qual partição está cada linha
   .groupBy("particao")
   .count()
   .orderBy("particao")
   .show())

# COMMAND ----------

# MAGIC %md
# MAGIC Agora você vai simular os 8 operadores. Primeiro, uma função, para não repetir o mesmo cálculo duas vezes: def dá um nome a um bloco de código que recebe um DataFrame e devolve outro

# COMMAND ----------

def particoes_por_fundo(df):
    # Em quantas partições diferentes aparece cada fundo?
    return (df
        .withColumn("particao", F.spark_partition_id())
        .groupBy("CNPJ_FUNDO_CLASSE")
        .agg(F.countDistinct("particao").alias("qtd_particoes"))
        .agg(F.max("qtd_particoes").alias("maximo"),
             F.round(F.avg("qtd_particoes"), 1).alias("media")))

# 8 operadores, cada um com as boletas de alguns dias do mês
particoes_por_fundo(bronze.repartition(8, "DT_COMPTC")).show()

# COMMAND ----------

# 8 operadores, mas cada fundo vai inteiro para um só
particoes_por_fundo(bronze.repartition(8, "CNPJ_FUNDO_CLASSE")).show()

# COMMAND ----------

# MAGIC %md
# MAGIC Transformações só montam um plano. O explain() mostra esse plano sem executar nada. Compare um narrow com um wide

# COMMAND ----------

# narrow: filtrar
so_fi = bronze.filter(F.col("TP_FUNDO_CLASSE") == "FI")
so_fi.explain()

# COMMAND ----------

# wide: agrupar por fundo
linhas_por_fundo = bronze.groupBy("CNPJ_FUNDO_CLASSE").count()
linhas_por_fundo.explain()

# COMMAND ----------

# agora sim, executar: os 5 fundos com mais linhas no mês
linhas_por_fundo.orderBy(F.desc("count")).show(5, truncate=False)