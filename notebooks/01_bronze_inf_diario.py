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

from functools import reduce
from pyspark.sql import functions as F

pasta = f"/Volumes/{catalog}/cvm/raw"
arquivos = [
    "inf_diario_fi_202311.csv",   # layout antigo: TP_FUNDO, CNPJ_FUNDO
    "inf_diario_fi_202312.csv",   # layout novo: ..._CLASSE e ID_SUBCLASSE
    "inf_diario_fi_202610.csv",
]

def ler(nome):
    # cada arquivo com o PRÓPRIO cabeçalho, mais as colunas de origem
    return (spark.read
            .option("header", True)
            .option("sep", ";")
            .csv(f"{pasta}/{nome}")
            .select("*",
                    F.col("_metadata.file_name").alias("_source_file"),
                    F.current_timestamp().alias("_ingested_at")))

partes = [ler(nome) for nome in arquivos]
for nome, parte in zip(arquivos, partes):
    print(nome, len(parte.columns), "colunas")

# junta pelo NOME da coluna; o que faltar num arquivo fica null
bronze = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), partes)
bronze.printSchema()

# COMMAND ----------

bronze.count()

# COMMAND ----------

# MAGIC %md
# MAGIC Passo 5 · Gravar a bronze (3 min)
# MAGIC

# COMMAND ----------

# DBTITLE 1,Passo 5 · Gravar a bronze
# Gravar a tabela bronze, com a origem de cada linha
# (_source_file e _ingested_at já foram adicionadas na leitura, na célula anterior)
(bronze.write.mode("overwrite")
            .option("overwriteSchema", "true")  # a tabela ganhou colunas novas
            .saveAsTable("cvm.bronze_inf_diario"))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*)       AS linhas,
# MAGIC        MIN(DT_COMPTC) AS primeira_data,
# MAGIC        MAX(DT_COMPTC) AS ultima_data
# MAGIC FROM cvm.bronze_inf_diario

# COMMAND ----------

# MAGIC %md
# MAGIC