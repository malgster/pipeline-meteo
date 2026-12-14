# Pipeline météo : lots, flux et restitution

Projet final du module Bases de données relationnelles et NoSQL (M1 IASI, 2026-2027).

Des mesures météo réelles d'Open-Meteo sont chargées par lots (historique), diffusées en continu
avec Kafka, stockées dans PostgreSQL et Redis, puis affichées dans un tableau de bord Streamlit.

```
API archive ──► lot (batch) ──► couche brute JSONL ──► nettoyage ──► PostgreSQL ──┐
API current ──► producteur ──► Kafka meteo.measures ──► consommateur ──► PostgreSQL ├─► Streamlit
  (ou rejeu de l'historique en simulation)        │                └──► Redis ────┘
                                                  └──► Kafka meteo.rejects (messages invalides)
```

## Lancer le projet de zéro

Prérequis : Docker avec Docker Compose v2. Aucun autre outil n'est nécessaire.

1. Cloner le dépôt, puis créer le fichier `.env` à partir du modèle et changer le mot de passe :
   ```bash
   cp .env.example .env          # Windows : Copy-Item .env.example .env
   ```
2. Tout démarrer :
   ```bash
   docker compose up --build
   ```
   Ordre de démarrage : Kafka, PostgreSQL et Redis ; le lot charge l'historique puis s'arrête ;
   le producteur et le consommateur démarrent ensuite ; le tableau de bord est disponible
   immédiatement.
3. Ouvrir le tableau de bord : <http://localhost:8501> (onglets « Historique » et « Temps réel »).

Par défaut le flux tourne en **mode simulation** (`SIMULATION=true`) : il rejoue l'historique sans
réseau, un pas toutes les 2 secondes. Pour interroger l'API en continu, mettre `SIMULATION=false`
dans `.env` puis `docker compose up -d producer`.

Sans réseau, le lot charge l'échantillon versionné `data/sample/history.jsonl` (5 stations,
35 jours) et le mode simulation rejoue ce même échantillon : le pipeline fonctionne entièrement
hors ligne. Remise à zéro complète : `docker compose down -v`.

## Cadrage

### API choisie

| | |
|---|---|
| API | Open-Meteo, gratuite et sans clé pour un usage non commercial |
| Historique (lots) | `https://archive-api.open-meteo.com/v1/archive` : données horaires interrogeables par dates (`start_date`, `end_date`) |
| Temps réel (flux) | `https://api.open-meteo.com/v1/forecast?current=...` : conditions actuelles |
| Mesures | température à 2 m (°C), humidité relative (%), précipitations (mm), vent à 10 m (km/h) |
| Points suivis | 5 villes : Paris, Lyon, Marseille, Lille, Brest (Open-Meteo travaille par coordonnées) |
| Fréquence de mise à jour | conditions actuelles au pas de 15 minutes (`interval: 900`) ; actualisation variable selon le modèle météo, de l'ordre de l'heure ; l'archive repose sur la réanalyse ERA5, publiée avec quelques jours de retard et complétée par les modèles de prévision pour les jours récents |
| Limites de débit | 600 appels par minute, 5 000 par heure, 10 000 par jour. Le mode réel en fait 480 par jour (5 villes toutes les 15 minutes), le lot 5 par exécution |
| Données personnelles | aucune |

### Clé naturelle

Une mesure est identifiée par **(station_id, measured_at)** : un point de mesure et un horodatage
UTC. C'est la clé primaire de `measurements` et la cible de tous les `ON CONFLICT`.

### Schéma PostgreSQL

Le fichier complet est [sql/schema.sql](sql/schema.sql), exécuté au premier démarrage de PostgreSQL.

```sql
CREATE TABLE stations (
    station_id TEXT PRIMARY KEY CHECK (station_id ~ '^[a-z0-9_-]+$'),
    name       TEXT             NOT NULL,
    latitude   DOUBLE PRECISION NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    longitude  DOUBLE PRECISION NOT NULL CHECK (longitude BETWEEN -180 AND 180)
);

CREATE TABLE measurements (
    station_id       TEXT          NOT NULL REFERENCES stations (station_id),
    measured_at      TIMESTAMPTZ   NOT NULL,
    temperature_c    NUMERIC(5, 2) CHECK (temperature_c BETWEEN -90 AND 60),
    humidity_pct     NUMERIC(5, 2) CHECK (humidity_pct BETWEEN 0 AND 100),
    precipitation_mm NUMERIC(6, 2) CHECK (precipitation_mm BETWEEN 0 AND 500),
    wind_speed_kmh   NUMERIC(6, 2) CHECK (wind_speed_kmh BETWEEN 0 AND 500),
    source           TEXT          NOT NULL CHECK (source IN ('batch', 'stream')),
    ingested_at      TIMESTAMPTZ   NOT NULL DEFAULT now(),
    PRIMARY KEY (station_id, measured_at),
    CHECK (num_nonnulls(temperature_c, humidity_pct, precipitation_mm, wind_speed_kmh) > 0)
);
CREATE INDEX measurements_measured_at_idx ON measurements (measured_at);

CREATE TABLE rejected_measures (
    reject_id    BIGSERIAL   PRIMARY KEY,
    source       TEXT        NOT NULL,
    reason       TEXT        NOT NULL,
    payload      JSONB       NOT NULL,
    payload_hash TEXT        NOT NULL,
    rejected_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (source, payload_hash)
);
```

Les contraintes `CHECK` reprennent les bornes du nettoyage : PostgreSQL reste cohérent même si
une donnée échappe au code. `source` distingue l'historique du flux. Le hachage de
`rejected_measures` évite qu'un lot relancé duplique ses rejets.

### Structures Redis

Redis ne contient que des indicateurs du moment, tous recalculables depuis PostgreSQL.

| Clé | Type | Contenu |
|---|---|---|
| `meteo:latest:<station>` | HASH | dernière mesure de la station (horodatage et 4 valeurs) |
| `meteo:ranking:temperature` | ZSET | stations classées par dernière température |
| `meteo:count:stream` | HASH | mesures insérées par le flux, par station |
| `meteo:count:rejects` | STRING | messages envoyés au topic de rejets |
| `meteo:last_event_at` | STRING | heure du dernier message traité |

### Clé Kafka

La clé des messages est **`station_id`** : toutes les mesures d'une même station vont dans la même
partition, donc l'ordre chronologique est garanti par station, ce qui suffit pour que la
« dernière valeur » de chaque station soit juste, tout en répartissant les stations sur
3 partitions.

## Traitement par lots

`python -m pipeline.batch` ([pipeline/batch.py](pipeline/batch.py)) :

1. **Extraction** : pour chaque station, appel de l'API archive sur `HISTORY_DAYS` jours (35 par
   défaut) au premier passage, ou depuis le jour du dernier chargement ensuite. Les réponses sont
   conservées telles quelles dans la **couche brute** : un fichier JSON Lines par exécution dans
   le volume `raw_data` (`data/raw/history/history_<horodatage>.jsonl`), une réponse par ligne
   avec l'URL et les paramètres de l'appel.
2. **Nettoyage** ([pipeline/cleaning.py](pipeline/cleaning.py)) : unités vérifiées et converties
   (°F, m/s, inch… vers °C, km/h, mm), dates converties en UTC ISO 8601, heures futures écartées,
   types et plages contrôlés, valeurs manquantes gardées à `NULL` (une ligne sans aucune valeur
   est rejetée), doublons de clé naturelle supprimés.
3. **Chargement idempotent** : `INSERT ... ON CONFLICT (station_id, measured_at) DO NOTHING`.
4. **Incrémental** : seules les mesures postérieures au dernier horodatage chargé par lots pour la
   station sont insérées.
5. **Rejets** : chaque ligne invalide va dans `rejected_measures` avec sa raison.

Relancer le lot ne crée aucun doublon : `docker compose run --rm batch`.

## Flux

**Producteur** ([pipeline/producer.py](pipeline/producer.py)). En mode réel, il interroge l'API
toutes les `POLL_INTERVAL_SECONDS` avec un délai maximal par requête (`HTTP_TIMEOUT_SECONDS`) et de
nouvelles tentatives sur 429, 5xx et erreurs réseau (attente exponentielle plafonnée à 60 s, ou
`Retry-After`). Une station en échec est sautée pour ce cycle sans arrêter les autres. Le
producteur Kafka est idempotent (`enable.idempotence`, `acks=all`).

**Mode simulation** ([pipeline/simulation.py](pipeline/simulation.py)) : à chaque pas, chaque station
reçoit une mesure horodatée « maintenant » dont les valeurs sont prises, dans l'ordre et en boucle,
dans son historique (couche brute, ou à défaut l'échantillon). Aucun réseau, aucune attente. Un
message sur `SIM_INVALID_EVERY` est volontairement invalide (5 variantes : hors plage, mauvais type,
station inconnue, date illisible, JSON invalide).

**Consommateur** ([pipeline/consumer.py](pipeline/consumer.py)), pour chaque message :

1. validation avec les mêmes règles que le lot ;
2. si invalide : publication dans `meteo.rejects` (raison, topic, partition, offset, message
   d'origine), sans arrêter le consommateur ;
3. sinon : `INSERT ... ON CONFLICT DO NOTHING` puis `COMMIT` dans PostgreSQL, puis mise à jour de
   Redis ;
4. **ensuite seulement**, validation de l'offset (`enable.auto.commit=false`, commit synchrone).

### Doublons et reprise après panne

Kafka garantit ici une livraison « au moins une fois » : après une panne, les messages dont l'offset
n'était pas validé sont relus. Chaque écriture est donc conçue pour supporter d'être rejouée.

- **PostgreSQL** : la clé naturelle et `ON CONFLICT DO NOTHING` font qu'une mesure relue n'est
  jamais insérée deux fois. `insert_measure` indique si la ligne était nouvelle.
- **Dernière valeur et classement Redis** : un script Lua atomique n'écrit la dernière valeur que si
  son horodatage est plus récent que celui stocké. Rejouer un message ancien ou déjà traité ne
  change rien.
- **Compteurs Redis** : ils n'avancent que si PostgreSQL a réellement inséré la ligne, donc un
  message rejoué n'est pas compté deux fois.
- **Recalcul au démarrage** : le consommateur recalcule dernières valeurs et compteurs depuis
  PostgreSQL. Une panne entre l'écriture PostgreSQL et la mise à jour Redis est ainsi corrigée au
  redémarrage suivant. Seul le compteur de rejets, simple indicateur, peut compter deux fois un
  rejet relu ; le topic `meteo.rejects` fait foi.
- **Panne passagère** (PostgreSQL, Redis ou Kafka indisponible) : la transaction est annulée, la
  lecture est repositionnée sur le message en échec, et il est retraité 5 secondes plus tard.
  Un message valide mais refusé par une contrainte PostgreSQL est rejeté au lieu de bloquer le flux.
- Les services `producer`, `consumer` et `dashboard` redémarrent automatiquement
  (`restart: unless-stopped`).

## Vérifications

```bash
# Historique rechargé sans doublon : relancer le lot, le nombre de lignes 'batch' ne change pas
docker compose run --rm batch
docker compose exec postgres psql -U meteo -d meteo -c "SELECT source, count(*) FROM measurements GROUP BY source"

# Message invalide envoyé dans le topic de rejets
docker compose exec producer python -m pipeline.producer --send-invalid
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic meteo.rejects --from-beginning --max-messages 5

# Reprise après panne du consommateur
docker compose restart consumer
docker compose logs -f consumer

# Couche brute
docker compose run --rm batch ls -l data/raw/history
```

Tests unitaires (nettoyage, validation, simulation) :

```bash
pip install -r requirements-dev.txt
pytest
```

## Structure du dépôt

```
docker-compose.yml   Kafka, PostgreSQL, Redis, lot, producteur, consommateur, Streamlit
Dockerfile           image Python unique pour les quatre services applicatifs
.env.example         variables documentées (le vrai .env n'est jamais versionné)
sql/schema.sql       schéma PostgreSQL
data/sample/         échantillon brut de l'historique, pour fonctionner sans réseau
pipeline/            code : config, stations, openmeteo, raw, cleaning, db, redis_store,
                     kafka_topics, batch, simulation, producer, consumer, dashboard
tests/               tests pytest
```

L'échantillon se régénère avec `docker compose run --rm -v ./data/sample:/app/data/sample batch python -m pipeline.batch --refresh-sample`.

## Répartition du travail

*À compléter par le binôme.*

| Membre | Contributions |
|---|---|
| Membre 1 | |
| Membre 2 | |

## Utilisation des outils d'IA

*À compléter et ajuster par le binôme.* Le squelette du projet (code, configuration Docker et
première version de ce README) a été produit avec un assistant IA (Claude Code), à partir du sujet.
Le binôme l'a ensuite relu, testé et modifié : préciser ici ce que chacun a vérifié, corrigé ou ajouté.
