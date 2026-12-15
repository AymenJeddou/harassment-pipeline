"""API REST exposant les tweets nettoyés stockés dans MongoDB.

Lancement : uvicorn main:app --reload
Documentation interactive : http://127.0.0.1:8000/docs
"""

import os

from fastapi import FastAPI, Query
from pymongo import MongoClient

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27018")

app = FastAPI(title="API de détection de harcèlement")

client = MongoClient(MONGO_URI)
collection = client["harassment_db"]["tweets"]

# _id est un ObjectId, non sérialisable en JSON : on l'exclut de toutes les lectures.
SANS_ID = {"_id": 0}


@app.get("/")
def accueil():
    return {"message": "Bienvenue dans l'API de détection de harcèlement !"}


@app.get("/tweets")
def lister_tweets(skip: int = Query(0, ge=0), limit: int = Query(10, ge=1, le=100)):
    """Liste paginée des tweets."""
    tweets = list(collection.find({}, SANS_ID).skip(skip).limit(limit))
    return {"skip": skip, "limit": limit, "count": len(tweets), "tweets": tweets}


@app.get("/stats")
def statistiques():
    """Total, répartition par type de harcèlement et longueur moyenne."""
    # Un seul aller-retour vers MongoDB : l'agrégation groupe par type,
    # et le dernier étage recompose le total et la moyenne globale.
    pipeline = [
        {
            "$group": {
                "_id": "$cyberbullying_type",
                "count": {"$sum": 1},
                "somme_longueurs": {"$sum": "$tweet_length"},
            }
        },
        {
            "$group": {
                "_id": None,
                "types": {"$push": {"k": "$_id", "v": "$count"}},
                "total": {"$sum": "$count"},
                "somme_longueurs": {"$sum": "$somme_longueurs"},
            }
        },
        {
            "$project": {
                "_id": 0,
                "total_tweets": "$total",
                "repartition_par_type": {"$arrayToObject": "$types"},
                "longueur_moyenne": {
                    "$round": [{"$divide": ["$somme_longueurs", "$total"]}, 2]
                },
            }
        },
    ]
    resultat = list(collection.aggregate(pipeline))
    if not resultat:
        return {"total_tweets": 0, "repartition_par_type": {}, "longueur_moyenne": 0}
    return resultat[0]
