# Databricks notebook source
# Onde guardar o arquivo
catalog = spark.sql("SELECT current_catalog()").first()[0]
print("Seu catálogo:", catalog)

spark.sql("CREATE SCHEMA IF NOT EXISTS cvm")       # a "pasta" do projeto
spark.sql("CREATE VOLUME IF NOT EXISTS cvm.raw")   # onde ficam os arquivos brutos
print(f"Volume pronto: /Volumes/{catalog}/cvm/raw")

# COMMAND ----------

import os, shutil, tempfile, zipfile

pasta = f"/Volumes/{catalog}/cvm/raw"
tmp = tempfile.mkdtemp()   # pasta temporária no disco local da máquina

for nome in sorted(os.listdir(pasta)):
    if not nome.endswith(".zip"):
        continue
    csv = nome.replace(".zip", ".csv")
    if os.path.exists(f"{pasta}/{csv}"):
        print("já extraído:", csv)
        continue
    with zipfile.ZipFile(f"{pasta}/{nome}") as z:
        z.extract(csv, tmp)                          # extrai no disco local...
    shutil.copy(f"{tmp}/{csv}", f"{pasta}/{csv}")   # ...e copia para o volume
    print("extraído:", csv)

# COMMAND ----------

from functools import reduce
from pyspark.sql import functions as F

def ler(nome):
    # cada arquivo com o PRÓPRIO cabeçalho, mais as colunas de origem
    return (spark.read
            .option("header", True)
            .option("sep", ";")
            .csv(f"{pasta}/{nome}")
            .select("*",
                    F.col("_metadata.file_name").alias("_source_file"),
                    F.current_timestamp().alias("_ingested_at")))

# 1. o que já está na bronze
carregados = {linha["_source_file"] for linha in
              spark.table("cvm.bronze_inf_diario").select("_source_file").distinct().collect()}

# 2. o que está no volume
no_volume = sorted(n for n in os.listdir(pasta)
                   if n.startswith("inf_diario_fi_") and n.endswith(".csv"))

# 3. a diferença
novos = [n for n in no_volume if n not in carregados]
print("já na bronze:", len(carregados), "| no volume:", len(no_volume), "| novos:", novos)

# COMMAND ----------

# DBTITLE 1,Passo 5 · Gravar a bronze
if novos:
    lote = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True),
                  [ler(n) for n in novos])
    (lote.write
        .mode("append")                     # acrescenta, não apaga
        .option("mergeSchema", "true")      # se um dia vier coluna nova
        .saveAsTable("cvm.bronze_inf_diario"))
    print("gravados:", len(novos), "arquivos")
else:
    print("nada novo para carregar")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*)       AS linhas,
# MAGIC        MIN(DT_COMPTC) AS primeira_data,
# MAGIC        MAX(DT_COMPTC) AS ultima_data
# MAGIC FROM cvm.bronze_inf_diario

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT _source_file,
# MAGIC        COUNT(*)                     AS linhas,
# MAGIC        COUNT(DISTINCT _ingested_at) AS cargas
# MAGIC FROM cvm.bronze_inf_diario
# MAGIC GROUP BY _source_file
# MAGIC ORDER BY _source_file

# COMMAND ----------

# MAGIC %md
# MAGIC