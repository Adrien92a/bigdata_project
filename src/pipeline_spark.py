"""
Pipeline DVF en PySpark : même traitement que src/pipeline.py (pandas),
pour comparer les temps d'exécution.
A lancer dans le service Vscode-pyspark d'Onyxia :
    python src/pipeline_spark.py
"""
import os
import time
from pyspark.sql import SparkSession, functions as F, Window

BUCKET = os.environ.get("BUCKET", "user-a-alexandrov-ece")
RAW = f"s3a://{BUCKET}/bigdata_project/raw/*.csv.gz"
OUT = f"s3a://{BUCKET}/bigdata_project/processed/spark"

t_start = time.time()
endpoint = os.environ.get("AWS_ENDPOINT_URL") or os.environ.get("AWS_S3_ENDPOINT", "")
endpoint = endpoint.replace("https://", "").replace("http://", "")
builder = (
    SparkSession.builder.appName("dvf_pipeline")
    # Mode local, mémoire limitée : évite que le service Onyxia soit tué (OOM)
    .master("local[2]")
    .config("spark.driver.memory", "1g")
    .config("spark.sql.shuffle.partitions", "8")
    # Accès "path-style" : s3.xxx/bucket au lieu de bucket.s3.xxx
    # (sinon le certificat HTTPS du S3 Onyxia ne correspond pas)
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
)
if endpoint:
    builder = builder.config("spark.hadoop.fs.s3a.endpoint", endpoint)
spark = builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
t_session = time.time() - t_start

COLS = [
    "id_mutation", "date_mutation", "nature_mutation", "valeur_fonciere",
    "code_commune", "nom_commune", "code_departement", "type_local",
    "surface_reelle_bati", "nombre_pieces_principales", "longitude", "latitude",
]

# ---------- 1. Lecture ----------
t0 = time.time()
df = spark.read.csv(RAW, header=True, inferSchema=True).select(*COLS)
df = df.cache()
n_raw = df.count()
print(f"[lecture] {n_raw:,} lignes en {time.time() - t0:.1f}s")

# ---------- 2. Nettoyage ----------
df = (
    df.dropDuplicates()
      .filter(F.col("nature_mutation") == "Vente")
      .filter(F.col("type_local").isin("Appartement", "Maison"))
      .dropna(subset=["valeur_fonciere", "surface_reelle_bati"])
      .filter(F.col("surface_reelle_bati") > 0)
)
w = Window.partitionBy("id_mutation")
df = (
    df.withColumn("nb_logements", F.count("*").over(w))
      .filter(F.col("nb_logements") == 1)
      .drop("nb_logements")
      .withColumn("prix_m2", F.col("valeur_fonciere") / F.col("surface_reelle_bati"))
      .filter(F.col("prix_m2").between(500, 20000))
      .withColumn("annee", F.year(F.to_date("date_mutation")))
)

# ---------- 3. Agrégation ----------
agg_dep = (
    df.groupBy("annee", "code_departement", "type_local")
      .agg(F.count("*").alias("nb_ventes"),
           F.percentile_approx("prix_m2", 0.5).alias("prix_m2_median"))
      .orderBy("annee", "code_departement", "type_local")
)

# ---------- 4. Écriture Parquet sur S3 ----------
df.write.mode("overwrite").parquet(f"{OUT}/dvf_clean")
agg_dep.write.mode("overwrite").parquet(f"{OUT}/prix_m2_departement")
n_final = spark.read.parquet(f"{OUT}/dvf_clean").count()

print(f"[qualité] {n_raw:,} lignes brutes -> {n_final:,} lignes finales")
print("[résultat] prix médian au m2 par département et par année")
agg_dep.show(truncate=False)

t_total = time.time() - t_start
print(f"[spark] démarrage de la session : {t_session:.1f}s")
print(f"[total] {t_total:.1f}s")

# ---------- 5. Mesure : lecture CSV.gz vs Parquet ----------
# Mêmes données brutes, deux formats : on compare le temps d'une même requête.
raw_csv = spark.read.csv(RAW, header=True, inferSchema=True)
raw_csv.write.mode("overwrite").parquet(f"{OUT}/raw_parquet")

def requete(d):
    return d.filter(F.col("type_local") == "Appartement") \
            .groupBy("code_departement").agg(F.avg("valeur_fonciere")).collect()

t0 = time.time(); requete(spark.read.csv(RAW, header=True, inferSchema=True))
t_csv = time.time() - t0
t0 = time.time(); requete(spark.read.parquet(f"{OUT}/raw_parquet"))
t_parquet = time.time() - t0
print(f"[mesure] même requête sur données brutes : CSV.gz {t_csv:.1f}s | Parquet {t_parquet:.1f}s")

spark.stop()
