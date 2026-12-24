# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: ingestão
# MAGIC
# MAGIC ## Descrição
# MAGIC _Descreva o objetivo do notebook, a regra de negócio, o autor e a data._
# MAGIC
# MAGIC ## Camada de origem
# MAGIC Sistema de origem / landing
# MAGIC
# MAGIC ## Tabela de origem
# MAGIC `catalogo.origem.tabela`
# MAGIC
# MAGIC ## Chave
# MAGIC Colunas que identificam o registro
# MAGIC
# MAGIC ## Carga
# MAGIC `full`: sobrescreve. `incremental`: acrescenta o que for novo pela coluna de controle.
# MAGIC
# MAGIC ## Parâmetros

# COMMAND ----------

dbutils.widgets.text("tabela_origem", "catalogo.origem.tabela")
dbutils.widgets.text("tabela_destino", "catalogo.bronze.tabela")
dbutils.widgets.text("chave", "id")  # chave composta: col1,col2
dbutils.widgets.dropdown("tipo_carga", "full", ['full', 'incremental'])
dbutils.widgets.text("coluna_controle", "data_atualizacao")

tabela_origem = dbutils.widgets.get("tabela_origem").strip()
tabela_destino = dbutils.widgets.get("tabela_destino").strip()
chaves = [c.strip() for c in dbutils.widgets.get("chave").split(",") if c.strip()]
tipo_carga = dbutils.widgets.get("tipo_carga")
coluna_controle = dbutils.widgets.get("coluna_controle").strip()

assert tabela_origem and tabela_destino, "Informe origem e destino"
assert chaves, "Informe a chave"

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# COMMAND ----------

# MAGIC %md
# MAGIC ## Leitura

# COMMAND ----------

df = spark.table(tabela_origem)

if tipo_carga == "incremental" and spark.catalog.tableExists(tabela_destino):
    assert coluna_controle, "Carga incremental exige coluna_controle"
    ultimo = spark.table(tabela_destino).agg(F.max(coluna_controle)).first()[0]
    if ultimo is not None:
        # >= evita perder registros empatados; a Silver remove as repetições
        df = df.filter(F.col(coluna_controle) >= F.lit(ultimo))

df = df.withColumn("_data_ingestao", F.current_timestamp())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gravação

# COMMAND ----------

modo = "overwrite" if tipo_carga == "full" else "append"
writer = df.write.format("delta").mode(modo)
if modo == "overwrite":
    writer = writer.option("overwriteSchema", "true")
writer.saveAsTable(tabela_destino)

# COMMAND ----------

total = spark.table(tabela_destino).count()
print(f"Carga concluída: {tabela_destino} com {total} registros")
