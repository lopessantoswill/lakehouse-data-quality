# Databricks notebook source
# Onde guardar o arquivo
catalog = spark.sql("SELECT current_catalog()").first()[0]
print("Seu catálogo:", catalog)

spark.sql("CREATE SCHEMA IF NOT EXISTS cvm")       # a "pasta" do projeto
spark.sql("CREATE VOLUME IF NOT EXISTS cvm.raw")   # onde ficam os arquivos brutos
print(f"Volume pronto: /Volumes/{catalog}/cvm/raw")

# COMMAND ----------

# MAGIC %md
# MAGIC Passo 4 · Ler e contar

# COMMAND ----------

# Ler o CSV do volume
path = f"/Volumes/{catalog}/cvm/raw/inf_diario_fi_202610.csv"

df = (spark.read
      .option("header", True)   # 1ª linha = nomes das colunas
      .option("sep", ";")       # a CVM separa por ponto e vírgula
      .csv(path))

df.printSchema()
display(df.limit(5))

# COMMAND ----------

df.count()

# COMMAND ----------

# MAGIC %md
# MAGIC Passo 5 · Gravar a bronze (3 min)
# MAGIC

# COMMAND ----------

# Gravar a tabela bronze, com a origem de cada linha
from pyspark.sql import functions as F

bronze = df.select(
    "*",
    F.col("_metadata.file_name").alias("_source_file"),   # de qual arquivo veio
    F.current_timestamp().alias("_ingested_at"),          # quando foi carregada
)

bronze.write.mode("overwrite").saveAsTable("cvm.bronze_inf_diario")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*)       AS linhas,
# MAGIC        MIN(DT_COMPTC) AS primeira_data,
# MAGIC        MAX(DT_COMPTC) AS ultima_data
# MAGIC FROM cvm.bronze_inf_diario

# COMMAND ----------

# MAGIC %md
# MAGIC