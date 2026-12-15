# Pipeline de données — Tweets de cyberharcèlement

Pipeline simple d'ingestion, de nettoyage, de stockage et d'exposition de tweets
liés au cyberharcèlement.

**CSV → nettoyage (pandas) → MongoDB → API REST (FastAPI)**, le tout orchestrable
par un DAG Airflow.

## Structure du projet

| Fichier | Rôle |
|---|---|
| `data_processing.py` | Lit le CSV, nettoie les tweets, insère dans MongoDB |
| `main.py` | API REST FastAPI (`/`, `/tweets`, `/stats`) |
| `dag.py` | DAG Airflow `simple_harassment_pipeline` (optionnel) |
| `docker-compose.yml` | Démarre MongoDB en un seul conteneur |
| `requirements.txt` | Dépendances Python |

## Prérequis

- Python 3.10 ou plus
- Docker (pour MongoDB)
- Le fichier `cyberbullying_tweets.csv` du dataset
  [Cyberbullying Classification](https://www.kaggle.com/datasets/andrewmvd/cyberbullying-classification),
  à placer dans `data/`

## Installation

```bash
python -m venv .venv
.venv\Scripts\activate          # Windows
# source .venv/bin/activate     # Linux / macOS
pip install -r requirements.txt
```

## Lancement

### 1. Démarrer MongoDB

```bash
docker compose up -d
```

MongoDB écoute sur `localhost:27017`. Les données survivent au redémarrage du
conteneur grâce au volume `mongo-data`.

### 2. Alimenter la base

```bash
python data_processing.py
```

Sortie attendue :

```
Lignes lues         : 47692
Après déduplication : 45071
Insérés dans MongoDB : 45071 documents
```

Le script est **idempotent** : il vide la collection avant d'insérer, donc on
peut le relancer sans créer de doublons.

### 3. Démarrer l'API

```bash
uvicorn main:app --reload
```

Documentation interactive (Swagger) : <http://127.0.0.1:8000/docs>

## Endpoints

| Méthode | Route | Description |
|---|---|---|
| GET | `/` | Message de bienvenue |
| GET | `/tweets?skip=0&limit=10` | Liste paginée des tweets |
| GET | `/stats` | Total, répartition par type, longueur moyenne |

Exemple de réponse de `/stats` :

```json
{
  "total_tweets": 45071,
  "repartition_par_type": {
    "religion": 7961,
    "age": 7934,
    "ethnicity": 7855,
    "not_cyberbullying": 7734,
    "gender": 7662,
    "other_cyberbullying": 5925
  },
  "longueur_moyenne": 126.25
}
```

## Modèle de données

Collection `tweets` de la base `harassment_db` :

```json
{
  "tweet_id": "3f2b1c8e-...",
  "cleaned_tweet_text": "ce tweet est propre",
  "cyberbullying_type": "gender",
  "tweet_length": 21,
  "ingestion_date": "2025-10-17T10:00:00Z"
}
```

## Règles de nettoyage

Appliquées dans cet ordre par la fonction `clean()` :

1. Passage en minuscules
2. Suppression des mentions `@user`
3. Suppression des URLs (`http://`, `https://`, `www.`)
4. Suppression de la ponctuation et des caractères spéciaux (apostrophes conservées)
5. Réduction des espaces multiples à un seul espace
6. Suppression des tweets devenus vides
7. Déduplication sur le texte nettoyé

Puis `tweet_length` est calculée sur le texte nettoyé et un `tweet_id` (UUID4)
est attribué à chaque tweet.

## Orchestration avec Airflow (optionnel)

Copier `dag.py` et `data_processing.py` dans le dossier `dags/` d'Airflow, puis :

```bash
airflow dags trigger simple_harassment_pipeline
```

Le DAG n'a pas de planification (`schedule=None`) : il se déclenche manuellement.

> Airflow ne fonctionne pas nativement sous Windows ; utiliser WSL ou Docker.

## Configuration

Deux variables d'environnement, avec des valeurs par défaut utilisables telles quelles :

| Variable | Défaut |
|---|---|
| `MONGO_URI` | `mongodb://localhost:27017` |
| `CSV_PATH` | `data/cyberbullying_tweets.csv` |
