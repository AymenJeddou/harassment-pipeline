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
| `dag.py` | DAG Airflow `simple_harassment_pipeline` (2 tâches) |
| `docker-compose.yml` | Démarre MongoDB, PostgreSQL et Airflow |
| `requirements.txt` | Dépendances Python |

## Prérequis

- Python 3.10 ou plus
- Docker (pour MongoDB et Airflow)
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

Trois conteneurs démarrent : MongoDB (`localhost:27018`), PostgreSQL (métadonnées
Airflow) et Airflow (<http://localhost:8080>). Les données survivent au
redémarrage grâce aux volumes Docker.

Pour n'utiliser que MongoDB, sans Airflow : `docker compose up -d mongo`.

### Pourquoi MongoDB sur le port 27018 ?

Le port 27017 est le port par défaut de MongoDB, et il est souvent déjà occupé
par une installation locale. Le conteneur est donc publié sur **27018** côté
machine hôte. À l'intérieur du réseau Docker, Airflow continue de joindre
MongoDB sur `mongo:27017` : seule la porte d'entrée depuis l'hôte change.

Si le port 27017 est libre sur votre machine, vous pouvez revenir au port
standard en modifiant la ligne `27018:27017` du `docker-compose.yml` et la
variable `MONGO_URI`.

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

## Orchestration avec Airflow

Airflow est inclus dans le `docker-compose.yml` : aucune installation locale
n'est nécessaire (Airflow ne fonctionne d'ailleurs pas nativement sous Windows).

```bash
docker compose up -d
```

Le DAG `simple_harassment_pipeline` enchaîne **deux tâches** :

```
clean_and_load  >>  check_data
```

| Tâche | Rôle |
|---|---|
| `clean_and_load` | Nettoie le CSV et remplit MongoDB (`data_processing.main`) |
| `check_data` | Contrôle qualité : base non vide, aucun document invalide (`data_processing.verify`) |

`check_data` lève une exception si le chargement est vide ou incomplet : la tâche
passe alors en échec au lieu de laisser croire que le pipeline a réussi.

### Déclencher le DAG

En ligne de commande :

```bash
docker exec harassment-airflow airflow dags unpause simple_harassment_pipeline
docker exec harassment-airflow airflow dags trigger simple_harassment_pipeline
```

Ou via l'interface web : <http://localhost:8080>, utilisateur `admin`, mot de
passe `airflow`.

Ces identifiants sont fixés par le fichier `airflow_passwords.json`, monté dans
le conteneur. Sans lui, Airflow génère un mot de passe aléatoire à chaque
recréation du conteneur, ce qui est peu pratique pour une démonstration.

Le DAG n'a pas de planification (`schedule=None`) : il se déclenche manuellement.

Sortie observée dans les logs des deux tâches :

```
Lignes lues         : 47692
Après déduplication : 45071
Insérés dans MongoDB : 45071 documents
Documents          : 45071
Types distincts    : 6
Documents invalides: 0
Contrôle qualité réussi.
```

### Pourquoi PostgreSQL dans le docker-compose ?

Airflow stocke ses métadonnées dans une base. Le défaut, SQLite, ne supporte pas
les écritures concurrentes du scheduler et du dag-processor : la base se
verrouille (`database is locked`) et le scheduler s'arrête, laissant les tâches
bloquées en `queued`. PostgreSQL règle le problème et correspond à ce qu'on
utilise réellement en production.

## Configuration

Deux variables d'environnement, avec des valeurs par défaut utilisables telles quelles :

| Variable | Défaut |
|---|---|
| `MONGO_URI` | `mongodb://localhost:27018` |
| `CSV_PATH` | `data/cyberbullying_tweets.csv` |
