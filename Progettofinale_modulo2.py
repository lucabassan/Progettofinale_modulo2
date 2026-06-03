import json
from pathlib import Path
from glob import glob
import dask.dataframe as dd
from pyspark.sql import SparkSession
from pyspark.sql.functions import sum
import matplotlib.pyplot as plt
from pyspark.sql.functions import col, round
from matplotlib.ticker import ScalarFormatter
import pandas as pd
import time

#ESERCIZIO 1: Ingestion e Limiti di Memoria (Pandas vs Dask)


#Task1
cartella = Path(r"C:\Users\PC\Documents\GitHub\data_local\json")


df = pd.concat(
    [pd.read_json(file, lines=True) for file in cartella.glob("*.jsonl")],
    ignore_index=True
)

totale_generale = 0.0
for file_path in cartella.glob("*.jsonl"):
    print(f"Sto leggendo: {file_path.name}")

    totale_file = 0.0
    with open(file_path, "r", encoding="utf-8") as file:
        for riga in file:
            dato = json.loads(riga)
            totale_file += float(dato.get("amount", 0))
            

    print(f"{file_path.name} -> Totale amount: {totale_file}")

    totale_generale += totale_file
    
print(f"totale generale: {totale_generale}")

#Task2
df_dask = dd.read_json(
    r"C:\Users\PC\Documents\GitHub\data_local\json\*.jsonl",
    lines=True
)

#il payment_type non esiste nei file, dunque ho sommato l'amount per regione !
medie_regione = df_dask.groupby("region_id")["amount"].mean().compute()

print("\nMedia amount per region_id:")
print(medie_regione)


#ESERCIZIO 2: Pipeline ETL con PySpark

#Task1
spark = SparkSession.builder \
    .appName("DataWarehousing") \
    .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem") \
    .getOrCreate()

files_trans = glob(r"C:\Users\PC\Documents\GitHub\data_local\parquet\transactions_batch_*.parquet")
files_prod = glob(r"C:\Users\PC\Documents\GitHub\data_local\parquet\products.parquet")
files_reg = glob(r"C:\Users\PC\Documents\GitHub\data_local\parquet\regions.parquet")

#Task2
transazioni = spark.read.parquet(*files_trans)
transazioni.show()
prodotti = spark.read.parquet(*files_prod)
prodotti.show()
regioni = spark.read.parquet(*files_reg)


#Task3

df_join1 = transazioni.join(prodotti, on="product_id", how="inner")
df_join1.show()
df_join2 = df_join1.join(regioni, on="region_id", how="inner")

df_pulito = df_join2.select(
    "transaction_id",
    "region_name",
    "category",
    "amount",
    "year"
)

#Task4
df_pulito.toPandas().to_parquet("data_local/processed_sales", partition_cols=["year"], engine="pyarrow")


#ESERCIZIO 3: Data Visualization (Reporting)

#Task1
fatturato_totale_categoria = df_pulito.groupBy("category").agg(
    sum("amount").alias("total_revenue"))

fatturato_totale_categoria = fatturato_totale_categoria.withColumn("total_revenue", round(col("total_revenue"), 2))

df_pandas = fatturato_totale_categoria.limit(10).toPandas()

#Task2
categorie = df_pandas["category"]
valori = df_pandas["total_revenue"]

plt.bar(categorie, valori, color='orange')

formatter = ScalarFormatter(useOffset=False, useMathText=False)
formatter.set_scientific(False)
plt.gca().yaxis.set_major_formatter(formatter)

plt.title("Fatturato totale per Categoria")
plt.xlabel("Categorie", labelpad=8)
plt.ylabel("Valori")

#Task3
plt.show()

#ESERCIZIO 4 (Bonus): Real-Time Streaming

#Task1
#Recupero la prima parte del blocco di codice in Task1@ESERCIZIO1:

#lista_df = []
#cartella = Path(r"C:\Users\PC\Documents\GitHub\data_local\json")

#for file_path in cartella.glob("*.jsonl"):
 #with open(file_path, "r", encoding="utf-8") as file:
   #df_singolo = pd.read_json(file, lines=True)
   #lista_df.append(df_singolo)


#Task2
numero_transazioni_regione = df.groupby("region_id")["quantity"].sum().to_dict()

for i in range(10): 
    agg_correnti = {k: v + i for k, v in numero_transazioni_regione.items()} 
    
    output = " | ".join([f"{k}: {v}" for k, v in agg_correnti.items()])

#Task3
    print(f"\rStato aggregazione: {output}", end="", flush=True)
    
    time.sleep(1)

print()



