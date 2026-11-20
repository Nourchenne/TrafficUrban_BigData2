"""Simulateur de flux : dépose des micro-lots CSV dans le dossier surveillé.

Chaque fichier contient une journée d'observations brutes (format UCI) prise
dans la période de test, que les modèles n'ont jamais vue. Les fichiers sont
écrits dans un dossier de préparation puis déplacés d'un seul coup dans le
dossier surveillé : Spark ne lit donc jamais un fichier à moitié écrit.

Utilisation depuis la racine du projet (dans un second terminal, pendant que
le notebook 05 tourne) :

    python -m src.stream_simulator --days 14 --delay 5
"""

import argparse
import os
import time
from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_SOURCE = PROJECT_ROOT / "data" / "raw" / "Metro_Interstate_Traffic_Volume.csv"
DEFAULT_INPUT_DIR = PROJECT_ROOT / "data" / "stream" / "input_stream"
DEFAULT_SPLIT_INFO = PROJECT_ROOT / "outputs" / "split_info.json"

RAW_COLUMNS = [
    "holiday", "temp", "rain_1h", "snow_1h", "clouds_all",
    "weather_main", "weather_description", "date_time", "traffic_volume",
]


def load_raw(source: Path) -> pd.DataFrame:
    """Lit le CSV brut sans transformer la valeur « None » de holiday en NaN."""
    df = pd.read_csv(source, keep_default_na=False, na_values=[""])
    df["date_time"] = pd.to_datetime(df["date_time"])
    return df[RAW_COLUMNS].sort_values("date_time").reset_index(drop=True)


def daily_batches(raw: pd.DataFrame, start, days: int):
    """Découpe la période [start, start + days) en une liste de journées."""
    start = pd.Timestamp(start)
    end = start + pd.Timedelta(days=days)
    period = raw[(raw["date_time"] >= start) & (raw["date_time"] < end)]
    return [
        (str(day), group)
        for day, group in period.groupby(period["date_time"].dt.date, sort=True)
    ]


def drop_file(batch: pd.DataFrame, input_dir: Path, name: str) -> Path:
    """Écrit un micro-lot puis le déplace atomiquement dans le dossier surveillé."""
    input_dir = Path(input_dir)
    staging_dir = input_dir.parent / "_staging"
    input_dir.mkdir(parents=True, exist_ok=True)
    staging_dir.mkdir(parents=True, exist_ok=True)

    tmp_path = staging_dir / f"{name}.csv"
    final_path = input_dir / f"{name}.csv"
    batch.to_csv(tmp_path, index=False, date_format="%Y-%m-%d %H:%M:%S")
    os.replace(tmp_path, final_path)
    return final_path


def first_replay_day(cutoff) -> pd.Timestamp:
    """Premier minuit après la date de coupure train/test."""
    cutoff = pd.Timestamp(cutoff)
    return cutoff.normalize() + pd.Timedelta(days=1)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--source", type=Path, default=DEFAULT_SOURCE)
    parser.add_argument("--input-dir", type=Path, default=DEFAULT_INPUT_DIR)
    parser.add_argument("--start", default=None,
                        help="Premier jour rejoué (défaut : lendemain de la coupure train/test)")
    parser.add_argument("--days", type=int, default=14)
    parser.add_argument("--delay", type=float, default=5.0,
                        help="Secondes entre deux fichiers")
    args = parser.parse_args()

    if args.start is None:
        import sys
        sys.path.insert(0, str(PROJECT_ROOT))
        from src.features import load_split_cutoff
        start = first_replay_day(load_split_cutoff(DEFAULT_SPLIT_INFO))
    else:
        start = pd.Timestamp(args.start)

    raw = load_raw(args.source)
    batches = daily_batches(raw, start, args.days)
    print(f"{len(batches)} micro-lots à partir du {start.date()} -> {args.input_dir}")

    for i, (day, batch) in enumerate(batches, start=1):
        path = drop_file(batch, args.input_dir, f"traffic_{day}")
        print(f"[{i}/{len(batches)}] {path.name} : {len(batch)} lignes")
        if i < len(batches):
            time.sleep(args.delay)


if __name__ == "__main__":
    main()
