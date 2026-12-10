# Évolution du prix au m² des logements à Paris (DVF 2024-2025)

## Auteurs
- ALEXANDROV, Adrien
- SIGONNEZ, Robin

## Prérequis
- Un compte sur l'Onyxia de l'école (https://onyxia.adm.adaltas.cloud) avec un bucket S3 personnel
- Service **Vscode-pyspark** (version 3.2.10, Spark 4, Python 3) lancé avec **4 CPU / 3800 Mi de RAM maximum** (avec 2000 Mi, Spark fait planter le service) : voir `k8s/`
- Python : `pandas`, `pyarrow`, `s3fs` (`pip install pandas pyarrow s3fs`)
- Les identifiants S3 sont injectés automatiquement par Onyxia (variables `AWS_*`)

## Dataset
- **Nom** : Demandes de valeurs foncières géolocalisées (DVF), DGFiP / Etalab
- **URL** : https://www.data.gouv.fr/datasets/demandes-de-valeurs-foncieres-geolocalisees
- **Licence** : Licence Ouverte / Open Licence 2.0
- **Date de téléchargement** : 09/12/2026
- **Taille** : 2 fichiers CSV.gz tels que publiés (Paris, 75 ; années 2024 et 2025) : 3,7 Mo

## Problématique
Comment le prix médian au m² des logements parisiens a-t-il évolué entre 2024 et 2025, arrondissement par arrondissement ?
Le pipeline nettoie les ventes DVF (doublons, ventes groupées, valeurs aberrantes) et produit un jeu de prix médians au m² par arrondissement, type de bien et année.
Le résultat est vérifié par deux implémentations indépendantes (pandas et Spark), et nous comparons aussi deux formats de stockage (CSV.gz et Parquet).

## Chemins S3
- Bucket : `s3://user-a-alexandrov-ece`
- Données brutes : `s3://user-a-alexandrov-ece/bigdata_project/raw/`
- Données traitées (pandas) : `s3://user-a-alexandrov-ece/bigdata_project/processed/`
- Données traitées (Spark) : `s3://user-a-alexandrov-ece/bigdata_project/processed/spark/`

## Reproduction
1. Lancer un service Vscode-pyspark (ressources ci-dessus), ouvrir un terminal, puis :
   ```bash
   cd ~/work && git clone https://github.com/Adrien92a/bigdata_project.git && cd bigdata_project
   ```
2. Télécharger les données et les déposer dans S3 (`raw/`) :
   ```bash
   mkdir -p ~/work/data && cd ~/work/data
   for an in 2024 2025; do
     wget -q -O dvf_75_$an.csv.gz https://files.data.gouv.fr/geo-dvf/latest/csv/$an/departements/75.csv.gz
   done
   aws s3 cp . s3://user-a-alexandrov-ece/bigdata_project/raw/ --recursive --exclude "*" --include "*.csv.gz"
   cd ~/work/bigdata_project
   ```
3. Pipeline pandas (quelques secondes) : `pip install pandas pyarrow s3fs -q && python src/pipeline.py`
4. Pipeline Spark (moins d'une minute) : `python -u src/pipeline_spark.py`
5. **Relance** : les deux scripts écrasent leurs sorties (`overwrite`) et peuvent être relancés sans rien nettoyer. Si le service a été supprimé, recommencer à l'étape 1 : les données restent dans S3, l'étape 2 n'est pas à refaire.
6. Pour utiliser un autre bucket : `export BUCKET=user-<votre-id>` avant les étapes 3 et 4.

Les secrets (tokens, clés S3) ont été retirés de `k8s/launch-vscode-pyspark-911715.sh`. Onyxia les régénère au lancement du service.
