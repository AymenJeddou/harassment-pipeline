"""Nettoyage du CSV de tweets et insertion dans MongoDB.

Usage : python data_processing.py [chemin/vers/cyberbullying_tweets.csv]
"""

import os
import re
import sys
import uuid
from datetime import datetime, timezone

import pandas as pd
from pymongo import MongoClient

# --- Configuration (surchargeable par variables d'environnement) ---
CSV_PATH = os.getenv("CSV_PATH", "data/cyberbullying_tweets.csv")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
DB_NAME = "harassment_db"
COLLECTION_NAME = "tweets"

# Une seule expression régulière pour tout ce qui doit disparaître :
# mentions @user, URLs http(s)://... ou www...., puis tout caractère
# qui n'est ni une lettre, ni un chiffre, ni une apostrophe, ni un espace.
NOISE = re.compile(r"@\w+|https?://\S+|www\.\S+|[^a-z0-9' ]+")


def clean(text: str) -> str:
    """Minuscules, suppression du bruit, espaces multiples réduits à un seul."""
    return " ".join(NOISE.sub(" ", str(text).lower()).split())


def build_documents(csv_path: str) -> list[dict]:
    """Lit le CSV, nettoie les tweets et retourne la liste des documents MongoDB."""
    df = pd.read_csv(csv_path)
    print(f"Lignes lues         : {len(df)}")

    # Nettoyage, puis déduplication sur le texte nettoyé
    df["cleaned_tweet_text"] = df["tweet_text"].map(clean)
    df = df[df["cleaned_tweet_text"] != ""]
    df = df.drop_duplicates(subset="cleaned_tweet_text")
    print(f"Après déduplication : {len(df)}")

    df["tweet_length"] = df["cleaned_tweet_text"].str.len()
    df["tweet_id"] = [str(uuid.uuid4()) for _ in range(len(df))]
    df["ingestion_date"] = datetime.now(timezone.utc)

    colonnes = [
        "tweet_id",
        "cleaned_tweet_text",
        "cyberbullying_type",
        "tweet_length",
        "ingestion_date",
    ]
    return df[colonnes].to_dict("records")


def load(documents: list[dict]) -> int:
    """Vide la collection puis insère les documents. Retourne le nombre inséré."""
    client = MongoClient(MONGO_URI)
    collection = client[DB_NAME][COLLECTION_NAME]

    # Rejouer le pipeline ne doit pas dupliquer les données : on repart de zéro.
    collection.delete_many({})
    collection.insert_many(documents)

    # Index : /stats et le filtre par type sont les requêtes les plus fréquentes.
    collection.create_index("cyberbullying_type")

    total = collection.count_documents({})
    client.close()
    return total


def verify() -> dict:
    """Contrôle qualité après chargement. Lève une erreur si la base est vide
    ou si des documents sont incomplets : la tâche Airflow échoue alors,
    au lieu de laisser passer silencieusement un chargement raté."""
    client = MongoClient(MONGO_URI)
    collection = client[DB_NAME][COLLECTION_NAME]

    total = collection.count_documents({})
    # Un document est invalide s'il manque un champ obligatoire ou si sa longueur est nulle.
    invalides = collection.count_documents(
        {
            "$or": [
                {"tweet_id": {"$exists": False}},
                {"cleaned_tweet_text": {"$exists": False}},
                {"cyberbullying_type": {"$exists": False}},
                {"tweet_length": {"$lte": 0}},
            ]
        }
    )
    types = len(collection.distinct("cyberbullying_type"))
    client.close()

    print(f"Documents          : {total}")
    print(f"Types distincts    : {types}")
    print(f"Documents invalides: {invalides}")

    if total == 0:
        raise ValueError("Contrôle échoué : la collection est vide.")
    if invalides > 0:
        raise ValueError(f"Contrôle échoué : {invalides} documents invalides.")

    print("Contrôle qualité réussi.")
    return {"total": total, "types": types}


def main(csv_path: str | None = None) -> None:
    # Le chemin est un paramètre, pas une lecture de sys.argv : appelée par
    # Airflow, la fonction verrait sinon les arguments de la commande airflow.
    csv_path = csv_path or CSV_PATH
    if not os.path.exists(csv_path):
        sys.exit(f"Fichier introuvable : {csv_path}")

    documents = build_documents(csv_path)
    total = load(documents)
    print(f"Insérés dans MongoDB : {total} documents")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else None)
