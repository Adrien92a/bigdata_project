"""
Affiche de vrais exemples de lignes pour chaque problème de qualité (pour le rapport).
    python src/exemples_qualite.py
"""
import os
import pandas as pd
import s3fs

BUCKET = os.environ.get("BUCKET", "user-a-alexandrov-ece")
endpoint = os.environ.get("AWS_ENDPOINT_URL") or os.environ["AWS_S3_ENDPOINT"]
if not endpoint.startswith("http"):
    endpoint = "https://" + endpoint
fs = s3fs.S3FileSystem(client_kwargs={"endpoint_url": endpoint},
                       key=os.environ["AWS_ACCESS_KEY_ID"],
                       secret=os.environ["AWS_SECRET_ACCESS_KEY"],
                       token=os.environ.get("AWS_SESSION_TOKEN"))

COLS = ["id_mutation", "date_mutation", "nature_mutation", "valeur_fonciere",
        "nom_commune", "type_local", "surface_reelle_bati", "id_parcelle", "lot1_numero"]
frames = []
for p in fs.glob(f"{BUCKET}/bigdata_project/raw/*.csv.gz"):
    with fs.open(p, "rb") as f:
        frames.append(pd.read_csv(f, compression="gzip", low_memory=False))
df = pd.concat(frames, ignore_index=True)
df = df[[c for c in COLS if c in df.columns]]
pd.set_option("display.width", 200)
pd.set_option("display.max_columns", 20)

def show(titre, d, n=3):
    print(f"\n=== {titre} : {len(d):,} lignes ===")
    print(d.head(n).to_string(index=False))

base = [c for c in COLS if c not in ("id_parcelle", "lot1_numero")]
show("Doublons sur les colonnes utiles", df[df.duplicated(subset=base, keep=False)].sort_values("id_mutation"))
show("Mutations qui ne sont pas des ventes", df[df["nature_mutation"] != "Vente"])
show("Lignes sans type de logement (dépendance, terrain, local...)",
     df[~df["type_local"].isin(["Appartement", "Maison"])])
log = df[df["type_local"].isin(["Appartement", "Maison"]) & (df["nature_mutation"] == "Vente")]
show("Logement sans prix ou sans surface", log[log["valeur_fonciere"].isna() | log["surface_reelle_bati"].isna()])
log = log.drop_duplicates(subset=base).dropna(subset=["valeur_fonciere", "surface_reelle_bati"])
multi = log[log.groupby("id_mutation")["id_mutation"].transform("size") > 1]
show("Ventes de plusieurs logements (prix total répété sur chaque ligne)", multi.sort_values("id_mutation"), 4)
seul = log[log.groupby("id_mutation")["id_mutation"].transform("size") == 1].copy()
seul["prix_m2"] = (seul["valeur_fonciere"] / seul["surface_reelle_bati"]).round(0)
show("Prix au m2 aberrant (< 500 ou > 20 000)",
     seul[~seul["prix_m2"].between(500, 20000)].sort_values("prix_m2"))
