# Databricks notebook source
# MAGIC %md
# MAGIC # Silver: tratamento
# MAGIC
# MAGIC ## Descrição
# MAGIC _Descreva o objetivo do notebook, a regra de negócio, o autor e a data._
# MAGIC
# MAGIC ## Camada de origem
# MAGIC Bronze
# MAGIC
# MAGIC ## Tabela de origem
# MAGIC `catalogo.bronze.tabela`
# MAGIC
# MAGIC ## Chave
# MAGIC Usada para remover duplicados e fazer o MERGE
# MAGIC
# MAGIC ## Carga
# MAGIC `merge`: atualiza e insere pela chave. `full`: sobrescreve.
# MAGIC
# MAGIC ## Parâmetros

# COMMAND ----------

dbutils.widgets.text("tabela_origem", "catalogo.bronze.tabela")
dbutils.widgets.text("tabela_destino", "catalogo.silver.tabela")
dbutils.widgets.text("chave", "id")  # chave composta: col1,col2
dbutils.widgets.dropdown("tipo_carga", "merge", ['merge', 'full'])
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
existe = spark.catalog.tableExists(tabela_destino)

if tipo_carga == "merge" and existe:
    ultimo = spark.table(tabela_destino).agg(F.max("_data_ingestao")).first()[0]
    if ultimo is not None:
        df = df.filter(F.col("_data_ingestao") >= F.lit(ultimo))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tratamento
# MAGIC Ajuste aqui tipos, nomes e regras de negócio.

# COMMAND ----------

for c in chaves:
    df = df.filter(F.col(c).isNotNull())

ordem = [F.col("_data_ingestao").desc()]
if coluna_controle:
    ordem.insert(0, F.col(coluna_controle).desc())

janela = Window.partitionBy(*chaves).orderBy(*ordem)
df = (df.withColumn("_rn", F.row_number().over(janela))
        .filter("_rn = 1")
        .drop("_rn")
        .withColumn("_data_processamento", F.current_timestamp()))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gravação

# COMMAND ----------

if tipo_carga == "full" or not existe:
    (df.write.format("delta").mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable(tabela_destino))
else:
    condicao = " AND ".join(f"t.`{c}` = s.`{c}`" for c in chaves)
    # não deixa um registro antigo sobrescrever um mais novo
    atualizar = f"s.`{coluna_controle}` >= t.`{coluna_controle}`" if coluna_controle else None
    (DeltaTable.forName(spark, tabela_destino).alias("t")
        .merge(df.alias("s"), condicao)
        .whenMatchedUpdateAll(condition=atualizar)
        .whenNotMatchedInsertAll()
        .execute())

# COMMAND ----------

total = spark.table(tabela_destino).count()
print(f"Carga concluída: {tabela_destino} com {total} registros")
