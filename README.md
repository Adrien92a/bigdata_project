# Prix au m² des logements à Paris, Lyon et Marseille (DVF 2024-2025)
Auteurs
ALEXANDROV, Adrien
SIGONNEZ, Robin
Prérequis
Un compte sur l'Onyxia de l'école (https://onyxia.adm.adaltas.cloud) avec un bucket S3 personnel
Service Vscode-pyspark (version 3.2.10, Spark 4, Python 3) lancé avec 4 CPU / 3800 Mi de RAM maximum (avec 2000 Mi, Spark fait planter le service) : voir k8s/
Python : pandas, pyarrow, s3fs (pip install pandas pyarrow s3fs)
Les identifiants S3 sont injectés automatiquement par Onyxia (variables AWS_*)
Dataset
Nom : Demandes de valeurs foncières géolocalisées (DVF), DGFiP / Etalab
URL : https://www.data.gouv.fr/datasets/demandes-de-valeurs-foncieres-geolocalisees
Licence : Licence Ouverte / Open Licence 2.0
Date de téléchargement : 09/12/2026
Taille : 6 fichiers CSV.gz (départements 13, 69, 75 ; années 2024 et 2025), 11,7 Mo compressés, 487 762 lignes
Problématique

Les prix de l'immobilier dans les trois plus grandes villes de France ont-ils continué d'évoluer entre 2024 et 2025, et dans quelle mesure ? Nous construisons un pipeline qui nettoie les ventes DVF et calcule le prix médian au m² des appartements et des maisons par département, commune et année. Nous comparons deux moteurs (pandas et Spark) et deux formats (CSV.gz et Parquet) sur ce traitement.

Chemins S3
Bucket : s3://user-a-alexandrov-ece
Données brutes : s3://user-a-alexandrov-ece/bigdata_project/raw/
Données traitées (pandas) : s3://user-a-alexandrov-ece/bigdata_project/processed/
Données traitées (Spark) : s3://user-a-alexandrov-ece/bigdata_project/processed/spark/
Reproduction
Lancer un service Vscode-pyspark (ressources ci-dessus), ouvrir un terminal, puis :
bash
cd ~/work && git clone https://github.com/Adrien92a/bigdata_project.git && cd bigdata_project
Télécharger les données et les déposer dans S3 (raw/) :
bash
mkdir -p ~/work/data && cd ~/work/data
for dep in 75 69 13; do for an in 2024 2025; do
  wget -q -O dvf_${dep}_$an.csv.gz https://files.data.gouv.fr/geo-dvf/latest/csv/$an/departements/$dep.csv.gz
done; done
aws s3 cp . s3://user-a-alexandrov-ece/bigdata_project/raw/ --recursive --exclude "*" --include "*.csv.gz"
cd ~/work/bigdata_project
Pipeline pandas (environ 4 s) : pip install pandas pyarrow s3fs -q && python src/pipeline.py
Pipeline Spark (environ 45 s) : python -u src/pipeline_spark.py
Relance : les deux scripts écrasent leurs sorties (overwrite) et peuvent être relancés sans rien nettoyer. Si le service a été supprimé, recommencer à l'étape 1 : les données restent dans S3, l'étape 2 n'est pas à refaire.
Pour utiliser un autre bucket : export BUCKET=user-<votre-id> avant les étapes 3 et 4.

Les secrets (tokens, clés S3) ont été retirés de k8s/launch-vscode-pyspark-911715.sh. Onyxia les régénère au lancement du service.
