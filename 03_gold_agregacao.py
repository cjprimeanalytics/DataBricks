# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: agregação
# MAGIC
# MAGIC ## Descrição
# MAGIC _Descreva o objetivo do notebook, a regra de negócio, o autor e a data._
# MAGIC
# MAGIC ## Camada de origem
# MAGIC Silver
# MAGIC
# MAGIC ## Tabela de origem
# MAGIC `catalogo.silver.tabela`
# MAGIC
# MAGIC ## Chave
# MAGIC Colunas de agrupamento (granularidade da tabela final)
# MAGIC
# MAGIC ## Carga
# MAGIC `full`: recalcula e sobrescreve.
# MAGIC
# MAGIC ## Parâmetros

# COMMAND ----------

dbutils.widgets.text("tabela_origem", "catalogo.silver.tabela")
dbutils.widgets.text("tabela_destino", "catalogo.gold.tabela")
dbutils.widgets.text("chave", "coluna_agrupamento")  # chave composta: col1,col2
dbutils.widgets.dropdown("tipo_carga", "full", ['full'])
dbutils.widgets.text("coluna_controle", "")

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

# COMMAND ----------

# MAGIC %md
# MAGIC ## Regra de negócio
# MAGIC Troque pelas métricas do projeto.

# COMMAND ----------

df_gold = (df.groupBy(*chaves)
             .agg(F.count(F.lit(1)).alias("qtd_registros"))
             .withColumn("_data_processamento", F.current_timestamp()))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gravação

# COMMAND ----------

(df_gold.write.format("delta").mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(tabela_destino))

# COMMAND ----------

total = spark.table(tabela_destino).count()
print(f"Carga concluída: {tabela_destino} com {total} registros")
