"""
Pipeline DVF : raw (S3) -> nettoyage -> processed (S3, Parquet)
A lancer dans un service VS Code Onyxia :
    pip install pandas pyarrow s3fs
    python src/pipeline.py
"""
import os
import time
import pandas as pd
import s3fs

BUCKET = os.environ.get("BUCKET", "user-a-alexandrov-ece")
RAW = f"{BUCKET}/bigdata_project/raw"
PROCESSED = f"{BUCKET}/bigdata_project/processed"

# Onyxia injecte automatiquement les identifiants S3 dans l'environnement
endpoint = os.environ.get("AWS_ENDPOINT_URL") or os.environ["AWS_S3_ENDPOINT"]
if not endpoint.startswith("http"):
    endpoint = "https://" + endpoint
fs = s3fs.S3FileSystem(
    client_kwargs={"endpoint_url": endpoint},
    key=os.environ["AWS_ACCESS_KEY_ID"],
    secret=os.environ["AWS_SECRET_ACCESS_KEY"],
    token=os.environ.get("AWS_SESSION_TOKEN"),
)

COLS = [
    "id_mutation", "date_mutation", "nature_mutation", "valeur_fonciere",
    "code_commune", "nom_commune", "code_departement", "type_local",
    "surface_reelle_bati", "nombre_pieces_principales", "longitude", "latitude",
]

# ---------- 1. Lecture des données brutes ----------
t0 = time.time()
frames = []
for path in fs.glob(f"{RAW}/*.csv.gz"):
    with fs.open(path, "rb") as f:
        frames.append(pd.read_csv(f, compression="gzip", usecols=COLS, low_memory=False))
df = pd.concat(frames, ignore_index=True)
print(f"[lecture] {len(df):,} lignes en {time.time() - t0:.1f}s")

# ---------- 2. Qualité des données (on compte chaque problème) ----------
quality = {"lignes_brutes": len(df)}

n = len(df); df = df.drop_duplicates()
quality["doublons_exacts"] = n - len(df)

n = len(df); df = df[df["nature_mutation"] == "Vente"]
quality["pas_une_vente"] = n - len(df)

n = len(df); df = df[df["type_local"].isin(["Appartement", "Maison"])]
quality["pas_un_logement"] = n - len(df)

n = len(df); df = df.dropna(subset=["valeur_fonciere", "surface_reelle_bati"])
quality["prix_ou_surface_manquant"] = n - len(df)

n = len(df); df = df[df["surface_reelle_bati"] > 0]
quality["surface_nulle"] = n - len(df)

# Une vente de plusieurs logements répète le prix total sur chaque ligne :
# le prix au m2 serait faux, on garde uniquement les ventes d'un seul logement.
n = len(df)
nb_logements = df.groupby("id_mutation")["id_mutation"].transform("size")
df = df[nb_logements == 1]
quality["ventes_multi_logements"] = n - len(df)

df["prix_m2"] = df["valeur_fonciere"] / df["surface_reelle_bati"]
n = len(df); df = df[df["prix_m2"].between(500, 20000)]
quality["prix_m2_aberrant"] = n - len(df)

quality["lignes_finales"] = len(df)
print("[qualité]")
for k, v in quality.items():
    print(f"  {k:28s} {v:>10,}")

# ---------- 3. Agrégation : prix médian au m2 par commune et par année ----------
df["date_mutation"] = pd.to_datetime(df["date_mutation"])
df["annee"] = df["date_mutation"].dt.year
agg = (
    df.groupby(["annee", "code_commune", "nom_commune", "type_local"])
      .agg(nb_ventes=("prix_m2", "size"), prix_m2_median=("prix_m2", "median"))
      .reset_index()
)
# Comparaison Paris (75) / Lyon-Rhône (69) / Marseille-Bouches-du-Rhône (13)
agg_dep = (
    df.groupby(["annee", "code_departement", "type_local"])
      .agg(nb_ventes=("prix_m2", "size"), prix_m2_median=("prix_m2", "median"))
      .reset_index()
)
print("[résultat] prix médian au m2 par département et par année")
print(agg_dep.to_string(index=False))

# Évolution 2024 -> 2025 du prix médian des appartements, par commune / arrondissement
appart = agg[agg["type_local"] == "Appartement"]
evol = appart.pivot_table(index=["code_commune", "nom_commune"], columns="annee",
                          values="prix_m2_median").dropna()
if {2024, 2025} <= set(evol.columns):
    evol["evolution_pct"] = (evol[2025] / evol[2024] - 1) * 100
    evol = evol.sort_values("evolution_pct").round(1)
    print("[résultat] évolution du prix médian au m2 des appartements 2024 -> 2025")
    print(evol.to_string())

# ---------- 4. Écriture sur S3 (Parquet) ----------
with fs.open(f"{PROCESSED}/dvf_clean.parquet", "wb") as f:
    df.to_parquet(f, index=False)
with fs.open(f"{PROCESSED}/prix_m2_commune.parquet", "wb") as f:
    agg.to_parquet(f, index=False)
with fs.open(f"{PROCESSED}/prix_m2_departement.parquet", "wb") as f:
    agg_dep.to_parquet(f, index=False)
with fs.open(f"{PROCESSED}/quality_report.csv", "w") as f:
    pd.Series(quality).to_csv(f, header=["nb_lignes"])
print(f"[écriture] {len(df):,} lignes nettoyées, {len(agg):,} lignes agrégées")
print(f"[total] {time.time() - t0:.1f}s")
