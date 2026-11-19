# Prédiction du trafic urbain et détection de congestion

Projet Big Data réalisé avec PySpark, Spark ML et Spark Structured Streaming.

## Objectif

À partir du jeu de données UCI *Metro Interstate Traffic Volume*, le projet :

1. analyse les facteurs qui influencent le volume de trafic ;
2. prédit le volume horaire de trafic ;
3. détecte trois niveaux de congestion : faible, moyen et élevé ;
4. simule l'arrivée de nouvelles observations avec Structured Streaming.

## État actuel

**Phase 1 - membre 1 : mise en place et exploration des données.**

Le prochain livrable est le notebook `notebooks/01_exploration.ipynb`, exécuté sur le fichier brut placé dans `data/raw/Metro_Interstate_Traffic_Volume.csv`.

## Structure

```text
TrafficUrbanBigData/
├── data/
│   ├── raw/                 # dataset original, non modifié
│   ├── processed/           # données préparées en Parquet
│   ├── stream_input/        # micro-lots CSV pour le streaming
│   └── output/              # sorties Spark
├── notebooks/
│   ├── 01_exploration.ipynb
│   ├── 02_preparation.ipynb
│   ├── 03_regression.ipynb
│   ├── 04_classification.ipynb
│   └── 05_streaming.ipynb
├── src/                     # fonctions réutilisables
├── models/                  # pipelines Spark ML sauvegardés
├── checkpoints/             # checkpoints Structured Streaming
├── outputs/                 # figures et métriques
├── requirements.txt
└── README.md
```

## Installation

```bash
python -m venv .venv
```

Sous Windows PowerShell :

```powershell
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

Télécharger ensuite le dataset UCI et placer le fichier CSV, sans le renommer, ici :

```text
data/raw/Metro_Interstate_Traffic_Volume.csv
```

## Règles de travail

- Ne jamais modifier le fichier de `data/raw/`.
- Chaque notebook doit pouvoir s'exécuter depuis la racine du projet.
- Faire un commit après chaque étape terminée et testée.
- Ne pas utiliser le jeu de test pour créer les seuils, entraîner les modèles ou choisir leurs paramètres.

## Passation au membre 2

La passation a lieu après le notebook de préparation. Elle doit contenir :

- les données préparées dans `data/processed/` ;
- un commit propre ;
- les choix de nettoyage et de variables expliqués ;
- le chemin exact vers le fichier Parquet à utiliser pour les modèles.
