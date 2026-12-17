# Prédiction du trafic urbain et détection de congestion avec PySpark

Projet Big Data réalisé avec PySpark, Spark ML et Spark Structured Streaming.

À partir de six années de mesures horaires sur l'autoroute I-94 (Minneapolis - Saint Paul), le projet :

- analyse les tendances du trafic selon l'heure, le jour, la météo et les jours fériés ;
- prédit le volume horaire de véhicules (régression) ;
- prédit un niveau de congestion faible, moyen ou élevé (classification) ;
- surveille un flux simulé de nouvelles observations et lève une alerte lorsqu'un créneau est majoritairement congestionné (Structured Streaming).

## Données

Jeu de données : **Metro Interstate Traffic Volume** (UCI Machine Learning Repository)
https://archive.ics.uci.edu/dataset/492/metro+interstate+traffic+volume

48 204 observations horaires, d'octobre 2012 à septembre 2018.

| Groupe | Variables |
|---|---|
| Cible | `traffic_volume` (véhicules par heure) |
| Temps | `date_time` |
| Météo | `temp` (kelvins), `rain_1h`, `snow_1h`, `clouds_all`, `weather_main`, `weather_description` |
| Contexte | `holiday` |

Le fichier n'est pas versionné. Après téléchargement, placer `Metro_Interstate_Traffic_Volume.csv` dans `data/raw/` sans le modifier.

## Structure du dépôt

```
TrafficUrban_BigData2/
├── data/
│   ├── raw/                  CSV d'origine (non versionné)
│   ├── processed/            traffic_features_clean.parquet (généré par le notebook 02)
│   └── stream/               micro-lots et sorties du streaming (générés par le notebook 05)
├── notebooks/
│   ├── 01_exploration.ipynb
│   ├── 02_preparation.ipynb
│   ├── 03_regression.ipynb
│   ├── 04_classification.ipynb
│   └── 05_streaming.ipynb
├── src/
│   ├── features.py           règles de préparation partagées entre batch et streaming
│   └── stream_simulator.py   dépôt progressif des micro-lots CSV
├── models/                   meilleurs pipelines Spark ML (générés par les notebooks 03 et 04)
├── outputs/                  métriques, figures et résultats du streaming
├── checkpoints/              checkpoints Structured Streaming (générés)
├── requirements.txt
└── README.md
```

Les dossiers générés (`data/processed`, `data/stream`, `models`, `checkpoints`) sont ignorés par Git : ils se reconstruisent en exécutant les notebooks.

## Installation (Windows)

Prérequis :

| Élément | Remarque |
|---|---|
| Python 3.x | |
| Java 17 | Obligatoire pour Spark. Par exemple : `winget install EclipseAdoptium.Temurin.17.JDK` |
| Hadoop winutils | `winutils.exe` et `hadoop.dll` dans `C:\Users\<utilisateur>\hadoop-3.3.6\bin` (chemin utilisé par les notebooks) |
| Visual C++ 2010 Redistributable | Nécessaire à `winutils.exe` (sinon erreur 0xC0000135) |

Environnement Python, depuis la racine du projet :

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

Les notebooks utilisent Spark 3.5.3 en mode local (`local[*]`) et des chemins relatifs à la racine du projet.

## Exécution

Ouvrir les notebooks avec `python -m jupyterlab` ou dans VS Code (kernel `.venv`), puis les exécuter dans l'ordre :

| Ordre | Notebook | Rôle | Produit |
|---|---|---|---|
| 1 | `01_exploration` | Schéma, qualité, tendances par heure, jour, météo et jours fériés | Graphiques d'analyse |
| 2 | `02_preparation` | Nettoyage et création des variables | `data/processed/traffic_features_clean.parquet` |
| 3 | `03_regression` | Séparation temporelle, comparaison de trois régressions | `outputs/split_info.json`, `outputs/regression_*`, `models/regression_best_pipeline` |
| 4 | `04_classification` | Seuils de congestion, comparaison de deux classifieurs | `outputs/classification_*`, `models/classification_best_pipeline` |
| 5 | `05_streaming` | Flux simulé, prédictions, fenêtres, alertes, checkpoints | `data/stream/output_stream/`, `outputs/streaming_*` |

Le notebook 04 réutilise la date de coupure écrite par le notebook 03 : il faut donc exécuter le 03 avant le 04. Le notebook 05 a besoin des deux modèles sauvegardés.

**Démonstration du streaming en direct.** Exécuter le notebook 05 jusqu'à la section 7 (requêtes démarrées), puis lancer dans un second terminal, depuis la racine du projet :

```powershell
python -m src.stream_simulator --days 14 --delay 5
```

Un fichier par journée est déposé toutes les 5 secondes dans `data/stream/input_stream`. Les requêtes le traitent dès son arrivée, ce qui est visible dans l'onglet Structured Streaming de la Spark UI (http://localhost:4040).

## Démarche

### Préparation

| Étape | Résultat |
|---|---|
| Lignes brutes | 48 204 |
| Doublons exacts supprimés | 17 |
| Volumes de trafic nuls supprimés | 2 |
| Températures à 0 K converties en valeur manquante | 10 |
| Valeur de pluie aberrante (9 831 mm/h) convertie en valeur manquante | 1 |
| **Lignes finales** | **48 185** |

Variables créées : `temp_c`, `hour`, `day_of_week`, `month`, `is_weekend`, `is_holiday`. Les valeurs manquantes ne sont pas remplies à cette étape : elles sont imputées dans les pipelines Spark ML, avec la médiane du jeu d'entraînement.

### Séparation temporelle

Les données sont triées par date et coupées à 80 % (pas de tirage aléatoire), pour que le modèle soit évalué sur une période qu'il n'a jamais vue.

| Jeu | Lignes | Période |
|---|---|---|
| Entraînement | 38 547 | 02/10/2012 → 01/11/2017 19 h |
| Test | 9 638 | 01/11/2017 20 h → 30/09/2018 |

Chaque pipeline enchaîne `Imputer` → `StringIndexer` → `OneHotEncoder` → `VectorAssembler` → modèle. Il est ajusté uniquement sur l'entraînement, et `traffic_volume` n'est jamais utilisé comme variable d'entrée.

## Résultats principaux

### Régression du volume de trafic (jeu de test)

| Modèle | RMSE | MAE | R² |
|---|---|---|---|
| **GBTRegressor** | **509** | **291** | **0,933** |
| RandomForestRegressor | 613 | 414 | 0,903 |
| LinearRegression | 1 760 | 1 541 | 0,200 |
| Référence : moyenne de l'entraînement | 1 968 | 1 722 | 0,000 |

Le GBT est retenu. Le modèle linéaire échoue parce que l'effet de l'heure n'est pas linéaire (creux la nuit, pics le matin et l'après-midi). L'heure explique l'essentiel des prédictions (environ 73 % de l'importance pour le GBT), loin devant le week-end et le jour de la semaine ; la météo a un effet faible.

### Classification du niveau de congestion (jeu de test)

Seuils calculés sur l'entraînement (33e et 66e percentiles) : faible ≤ 2 157 < moyen ≤ 4 547 < élevé. Les trois classes représentent chacune environ un tiers des observations.

| Modèle | Accuracy | F1 pondéré |
|---|---|---|
| **RandomForestClassifier** | **0,859** | **0,859** |
| LogisticRegression | 0,651 | 0,647 |
| Référence : classe majoritaire | 0,338 | 0,171 |

Les erreurs du RandomForest portent presque uniquement sur des classes voisines : aucune heure « élevée » n'est prédite « faible ». La classe moyenne est la plus difficile (rappel 0,76), car elle correspond aux heures de transition.

### Surveillance en streaming

Quatorze journées de la période de test (du 2 au 15 novembre 2017) sont rejouées sous forme de micro-lots CSV, à raison d'un fichier par jour. Structured Streaming lit chaque fichier, applique les mêmes règles de préparation que le notebook 02, prédit le volume et le niveau de congestion, puis agrège les résultats par fenêtre de 3 heures sur le temps de l'événement, avec un watermark de 6 heures.

| Indicateur sur le flux | Valeur |
|---|---|
| Observations traitées | 416 |
| MAE du volume prédit | 323 véhicules/heure |
| RMSE du volume prédit | 436 véhicules/heure |
| Accuracy du niveau de congestion | 0,894 |

Les alertes se déclenchent sur les créneaux de journée en semaine et jamais le week-end. Le détail des alertes levées et attendues est enregistré dans `outputs/streaming_summary.json`. Le notebook montre aussi que :

- après un arrêt, les requêtes reprennent grâce au checkpoint sans relire les fichiers déjà traités ;
- les observations arrivées après le watermark reçoivent une prédiction mais ne modifient plus les fenêtres déjà closes.

Nous avons choisi des fenêtres fixes de 3 heures, adaptées à la granularité horaire des données. Ce choix permet de regrouper plusieurs observations, de distinguer les périodes de pointe et de déclencher des alertes lorsque plus de 50 % des observations sont classées en congestion élevée.

## Limites

- Une seule station de mesure et un test d'environ onze mois : les résultats ne se transposent pas directement à d'autres axes ou d'autres années.
- Les modèles ne connaissent pas le trafic des heures précédentes. Ils prédisent un profil typique et ne détectent pas les incidents, travaux ou événements imprévus.
- Les hyperparamètres sont fixés a priori, sans réglage par validation croisée temporelle.
- Le flux est simulé à vitesse accélérée à partir de données historiques, et non alimenté par des capteurs en temps réel.
