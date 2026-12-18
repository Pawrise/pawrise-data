# Pawrise Care - Data

Ce dépôt regroupe l'ingestion, la validation, le garde-fou et le stockage des données du collier pour le projet Pawrise Care (EIP Epitech). Le périmètre est strictement Data Engineering : la pipeline s'arrête au stockage dans TimescaleDB/pgvector, qui servira de source de vérité au module IA externe, porté par Yassine.

---

## Contexte et principes

Le système repose sur trois règles simples :

- **Anonymisation** : aucune donnée personnelle n'est manipulée ici, seulement un identifiant de collier unique (`anonymous_collar_id`).
- **Garde-fou déterministe** : repérer les urgences vitales dès l'entrée pour bloquer l'IA si l'animal est en danger.
- **IA en cage (module externe, porté par Yassine)** : l'IA n'a pas le droit de poser un diagnostic médical (Code rural, article L243-1). Son rôle se limitera à contextualiser la donnée et orienter le propriétaire. Yassine gère tout ce côté : la chatbox, la récupération des données et la réception des alertes critiques. Aucune logique d'IA n'existe dans ce dépôt.

---

## Architecture

Vue d'ensemble du flux, du capteur jusqu'au stockage et aux alertes. Le service Data ne consomme que `dog_metrics_topic` et reste stateless : l'`AnomalyDetector` ne décide qu'à partir du payload.

<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1060 580" width="100%" role="img" aria-labelledby="arch-title arch-desc" font-family="-apple-system, 'Segoe UI', Helvetica, Arial, sans-serif">
<title id="arch-title">Architecture Pawrise Care : du capteur IoT à TimescaleDB</title>
<desc id="arch-desc">Le capteur IoT publie en MQTT sur Mosquitto. Le pont mqtt_ingestion.py (pôle Data) valide, enrichit puis publie sur Kafka dog_metrics_topic. Le MetricsConsumer valide avec Pydantic (échecs en DLQ) et applique l'AnomalyDetector : les mesures normales vont dans TimescaleDB, les urgences sur critical_alerts_topic et dans la table critical_alerts. Prometheus et Grafana supervisent le pipeline.</desc>
<defs>
<marker id="arr" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" fill="#475569"/></marker>
<marker id="arr-red" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" fill="#D64545"/></marker>
<marker id="arr-green" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" fill="#2E9E6B"/></marker>
<marker id="arr-grey" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" fill="#94A3B8"/></marker>
</defs>
<rect x="0" y="0" width="1060" height="580" rx="14" fill="#FFFFFF"/>
<!-- ZONE 1 -->
<rect x="20" y="20" width="280" height="540" rx="12" fill="#EEF5FD" stroke="#4C8DD6" stroke-width="1.5"/>
<text x="160" y="48" text-anchor="middle" font-size="14" font-weight="700" fill="#1D4E89">ZONE 1 · Edge</text>
<text x="160" y="66" text-anchor="middle" font-size="12" fill="#4B6A8F">Collier connecté</text>
<rect x="40" y="100" width="240" height="90" rx="8" fill="#FFFFFF" stroke="#4C8DD6" stroke-width="1.5"/>
<text x="160" y="126" text-anchor="middle" font-size="14" font-weight="700" fill="#1F2937">Capteur IoT</text>
<text x="160" y="148" text-anchor="middle" font-size="12" fill="#475569">Fréquence cardiaque · respiratoire</text>
<text x="160" y="166" text-anchor="middle" font-size="12" fill="#475569">Température · accéléromètre</text>
<rect x="40" y="215" width="240" height="80" rx="8" fill="#FFFFFF" stroke="#94A3B8" stroke-width="1.2" stroke-dasharray="5 4"/>
<text x="160" y="240" text-anchor="middle" font-size="12" font-weight="700" fill="#1F2937">Mesures brutes</text>
<text x="160" y="260" text-anchor="middle" font-size="11" fill="#475569" font-family="ui-monospace, Menlo, Consolas, monospace">anonymous_collar_id</text>
<text x="160" y="278" text-anchor="middle" font-size="11" fill="#475569">UUID v4 · aucune donnée nominative</text>
<!-- ZONE 2 -->
<rect x="350" y="20" width="280" height="540" rx="12" fill="#FFF4EA" stroke="#E0782B" stroke-width="1.5"/>
<text x="490" y="48" text-anchor="middle" font-size="14" font-weight="700" fill="#9A4A0F">ZONE 2 · Ingestion (Data)</text>
<text x="490" y="66" text-anchor="middle" font-size="12" fill="#9A6A42">Mosquitto, pont MQTT, Kafka</text>
<rect x="370" y="100" width="240" height="60" rx="8" fill="#FFFFFF" stroke="#E0782B" stroke-width="1.5"/>
<text x="490" y="126" text-anchor="middle" font-size="14" font-weight="700" fill="#1F2937">Mosquitto (MQTT)</text>
<text x="490" y="145" text-anchor="middle" font-size="11" fill="#475569" font-family="ui-monospace, Menlo, Consolas, monospace">pawrise/+/telemetry</text>
<rect x="370" y="190" width="240" height="95" rx="8" fill="#FFFFFF" stroke="#E0782B" stroke-width="1.5"/>
<text x="490" y="214" text-anchor="middle" font-size="14" font-weight="700" fill="#1F2937">Pont MQTT → Kafka</text>
<text x="490" y="236" text-anchor="middle" font-size="11" fill="#475569" font-family="ui-monospace, Menlo, Consolas, monospace">mqtt_ingestion.py</text>
<text x="490" y="254" text-anchor="middle" font-size="11" fill="#475569">Pydantic · bpm lissé</text>
<text x="490" y="272" text-anchor="middle" font-size="11" fill="#475569">profil chien simulé · backend à venir</text>
<rect x="365" y="315" width="250" height="160" rx="10" fill="#FFFFFF" stroke="#475569" stroke-width="1.5"/>
<text x="490" y="336" text-anchor="middle" font-size="12" font-weight="700" fill="#1F2937">Apache Kafka</text>
<rect x="378" y="348" width="224" height="42" rx="8" fill="#FFF7ED" stroke="#E0782B" stroke-width="1.5"/>
<text x="490" y="366" text-anchor="middle" font-size="12" font-weight="700" fill="#1F2937" font-family="ui-monospace, Menlo, Consolas, monospace">dog_metrics_topic</text>
<text x="490" y="381" text-anchor="middle" font-size="10.5" fill="#6B7280">santé</text>
<rect x="378" y="406" width="224" height="42" rx="8" fill="#F8FAFC" stroke="#94A3B8" stroke-width="1.5"/>
<text x="490" y="424" text-anchor="middle" font-size="12" font-weight="700" fill="#1F2937" font-family="ui-monospace, Menlo, Consolas, monospace">dog_telemetry_topic</text>
<text x="490" y="439" text-anchor="middle" font-size="10.5" fill="#6B7280">GPS · batterie</text>
<!-- ZONE 3 -->
<rect x="680" y="20" width="360" height="540" rx="12" fill="#EEF9F3" stroke="#2E9E6B" stroke-width="1.5"/>
<text x="860" y="48" text-anchor="middle" font-size="14" font-weight="700" fill="#17694A">ZONE 3 · Service Data (Python)</text>
<text x="860" y="66" text-anchor="middle" font-size="12" fill="#4A8068">Pawrise Care Data</text>
<rect x="700" y="90" width="320" height="50" rx="8" fill="#FFFFFF" stroke="#2E9E6B" stroke-width="1.5"/>
<text x="860" y="112" text-anchor="middle" font-size="14" font-weight="700" fill="#1F2937">MetricsConsumer</text>
<text x="860" y="129" text-anchor="middle" font-size="11" fill="#475569" font-family="ui-monospace, Menlo, Consolas, monospace">consomme dog_metrics_topic</text>
<rect x="700" y="165" width="200" height="50" rx="8" fill="#FFFFFF" stroke="#2E9E6B" stroke-width="1.5"/>
<text x="800" y="187" text-anchor="middle" font-size="14" font-weight="700" fill="#1F2937">Validateur Pydantic</text>
<text x="800" y="204" text-anchor="middle" font-size="11" fill="#475569" font-family="ui-monospace, Menlo, Consolas, monospace">DogMetric.model_validate()</text>
<rect x="700" y="240" width="320" height="70" rx="8" fill="#FFFFFF" stroke="#2E9E6B" stroke-width="2"/>
<text x="860" y="263" text-anchor="middle" font-size="14" font-weight="700" fill="#1F2937">AnomalyDetector</text>
<text x="860" y="282" text-anchor="middle" font-size="11" fill="#475569" font-family="ui-monospace, Menlo, Consolas, monospace">evaluate()</text>
<text x="860" y="299" text-anchor="middle" font-size="11" fill="#475569">Garde-fou déterministe · stateless</text>
<rect x="700" y="350" width="155" height="70" rx="8" fill="#E3F5EC" stroke="#2E9E6B" stroke-width="1.5"/>
<text x="777" y="374" text-anchor="middle" font-size="13" font-weight="700" fill="#1F2937">TimescaleDB</text>
<text x="777" y="392" text-anchor="middle" font-size="11" fill="#475569">hypertable</text>
<text x="777" y="408" text-anchor="middle" font-size="11" fill="#475569" font-family="ui-monospace, Menlo, Consolas, monospace">dog_metrics</text>
<rect x="865" y="350" width="155" height="70" rx="8" fill="#FDECEC" stroke="#D64545" stroke-width="1.5"/>
<text x="942" y="374" text-anchor="middle" font-size="13" font-weight="700" fill="#1F2937">Critical Handoff</text>
<text x="942" y="394" text-anchor="middle" font-size="10.5" fill="#475569" font-family="ui-monospace, Menlo, Consolas, monospace">critical_alerts_topic</text>
<text x="942" y="410" text-anchor="middle" font-size="10.5" fill="#475569" font-family="ui-monospace, Menlo, Consolas, monospace">+ table critical_alerts</text>
<rect x="915" y="165" width="105" height="50" rx="8" fill="#FFFFFF" stroke="#94A3B8" stroke-width="1.2" stroke-dasharray="5 4"/>
<text x="967" y="187" text-anchor="middle" font-size="12" font-weight="700" fill="#64748B">DLQ</text>
<text x="967" y="204" text-anchor="middle" font-size="9.5" fill="#64748B" font-family="ui-monospace, Menlo, Consolas, monospace">dog_metrics_dlq</text>
<rect x="700" y="440" width="320" height="50" rx="8" fill="#FFFFFF" stroke="#2E9E6B" stroke-width="1.2"/>
<text x="860" y="460" text-anchor="middle" font-size="12" font-weight="700" fill="#1F2937">Prometheus + Grafana</text>
<text x="860" y="477" text-anchor="middle" font-size="11" fill="#475569">métriques consumer et pont · 8 alertes</text>
<rect x="700" y="505" width="320" height="42" rx="8" fill="#FFFFFF" stroke="#94A3B8" stroke-width="1.2" stroke-dasharray="5 4"/>
<text x="860" y="522" text-anchor="middle" font-size="11" font-weight="700" fill="#64748B" font-family="ui-monospace, Menlo, Consolas, monospace">dog_telemetry_topic</text>
<text x="860" y="538" text-anchor="middle" font-size="11" fill="#64748B">ignoré par la Data</text>
<!-- FLUX -->
<path d="M900,190 H915" fill="none" stroke="#94A3B8" stroke-width="1.5" stroke-dasharray="5 4" marker-end="url(#arr-grey)"/>
<path d="M280,130 H370" fill="none" stroke="#475569" stroke-width="1.8" marker-end="url(#arr)"/>
<text x="325" y="122" text-anchor="middle" font-size="11" font-weight="700" fill="#475569">MQTT</text>
<path d="M490,160 V190" fill="none" stroke="#475569" stroke-width="1.8" marker-end="url(#arr)"/>
<path d="M490,285 V315" fill="none" stroke="#475569" stroke-width="1.8" marker-end="url(#arr)"/>
<path d="M602,369 H645 V115 H700" fill="none" stroke="#475569" stroke-width="1.8" marker-end="url(#arr)"/>
<path d="M602,427 H665 V526 H700" fill="none" stroke="#94A3B8" stroke-width="1.5" stroke-dasharray="5 4" marker-end="url(#arr-grey)"/>
<path d="M800,140 V165" fill="none" stroke="#475569" stroke-width="1.8" marker-end="url(#arr)"/>
<path d="M800,215 V240" fill="none" stroke="#475569" stroke-width="1.8" marker-end="url(#arr)"/>
<path d="M860,310 V330 H777 V350" fill="none" stroke="#2E9E6B" stroke-width="1.8" marker-end="url(#arr-green)"/>
<path d="M860,330 H942 V350" fill="none" stroke="#D64545" stroke-width="1.8" marker-end="url(#arr-red)"/>
<text x="815" y="324" text-anchor="middle" font-size="10.5" font-weight="700" fill="#17694A">NORMAL</text>
<text x="905" y="324" text-anchor="middle" font-size="10.5" font-weight="700" fill="#B83232">URGENCE</text>
</svg>

---

## Format des données (Le Payload)

Le collier publie en MQTT sur `pawrise/+/telemetry` (`device_id`, `temperature`, `activity`, `fsm_state`). Le script `mqtt_ingestion.py` (pôle Data) enrichit le message, le valide avec Pydantic et le publie sur Kafka `dog_metrics_topic`. Le payload Kafka est purement numérique et anonyme (aucun texte libre) :

- `anonymous_collar_id` (UUID v4) : l'ID unique du collier.
- `recorded_at` (Datetime) : l'heure exacte de la mesure.
- `bpm` (Int, 20-400) : le rythme cardiaque.
- `respiratory_rate` (Int, 1-150) : la fréquence respiratoire.
- `temperature` (Float, 30-45) : la température corporelle en °C.
- `activity` : `REST` | `WALKING` | `RUNNING` | `AGITATED`.
- `fsm_state` : état de la machine à états du collier (`ESCAPE`, `LOW POWER`, etc.).
- `weight_kg` (Float, > 0), `age_months` (Int, >= 0), `breed_size` (`small` | `medium` | `large`) : enrichissement du profil du chien.
- `bpm_moving_avg` (Float, optionnel) : bpm lissé, calculé à l'ingestion.

Pydantic (`DogMetric`) rejette les valeurs corrompues (comme un BPM négatif) ou hors bornes.

## Lien avec le Backend

Puisqu'on ne stocke aucun nom de chien ni d'utilisateur (Anonymisation), comment ça marche côté client ?

Le backend (Rust) reste la source des métadonnées du chien (poids, âge, taille). Le backend et notre pipeline Data ne se parlent pas directement, ils passent par Kafka et par la base. Le backend gère la vraie base utilisateurs (ex: Adam a un chien Rex qui porte le collier XYZ). 
Quand l'application s'ouvre, le backend lit l'historique (dont les agrégats journaliers `daily_dog_metrics`) et écoute les alertes `critical_alerts_topic` (ou lit `critical_alerts`) du collier XYZ. Il récupère nos données, et c'est le backend qui se charge de recoller le nom "Rex" sur les graphiques avant de l'afficher.

## Lien avec le module IA

Le module IA se branche sur nos sorties :

- **Données** : il lit TimescaleDB (`dog_metrics`, agrégat `daily_dog_metrics`) pour contextualiser ses réponses dans la chatbox.
- **Alertes critiques** : il les lit dans la table `critical_alerts` de TimescaleDB (requête SQL, historique conservé). Chaque alerte est aussi publiée sur `critical_alerts_topic` pour une réaction en temps réel. Une mesure critique ne passe jamais par l'IA : l'alerte part directement.
- **Résultats** : il peut stocker ses analyses dans `ai_insights` (`context_summary`, `embedding`), prévue et vide pour l'instant.

Les modalités exactes (compte de base en lecture seule, colonnes dont il a besoin) sont à fixer avec Yassine.

---

## Fonctionnement de la pipeline

Le traitement s'organise comme une chaîne étape par étape :

0. **Ingestion IoT** : `mqtt_ingestion.py` reçoit la télémétrie MQTT (Mosquitto), l'enrichit (moyenne mobile du bpm, et profil du chien : poids, âge, taille, simulé pour l'instant par `mock_enrich()` en attendant la source réelle côté backend), la valide et la publie sur `dog_metrics_topic`.
1. **Écoute** : le `MetricsConsumer` lit `dog_metrics_topic` en direct, par micro-lots, avec commit manuel des offsets.
2. **Validation** : Pydantic vérifie que la donnée est bien formée et cohérente. Les messages invalides partent en DLQ (`dog_metrics_dlq`).
3. **Garde-fou** : `AnomalyDetector.evaluate()` applique des seuils déterministes selon la taille du chien, son activité et son état (les seuils sont relevés en effort). Il est stateless : aucune requête BDD.
4. **Aiguillage** :
   - Critique : alerte publiée sur `critical_alerts_topic` (Critical Handoff), puis enregistrée dans la table `critical_alerts` (si l'écriture échoue, le message part en DLQ : l'alerte Kafka est déjà partie).
   - Normale : insertion en lot dans l'hypertable TimescaleDB `dog_metrics` (si l'insertion échoue, le lot part en DLQ).
5. **Observabilité** : chaque flush de lot journalise le volume inséré, le temps d'exécution et le nombre de messages envoyés en DLQ, et alimente les métriques Prometheus visibles dans Grafana.

---

## État du projet

### Avancement par follow-up

**Follow-up 1 (septembre à 9 octobre) : MVP**
- Infra Docker : Kafka, PostgreSQL avec TimescaleDB et pgvector.
- Validation des mesures avec Pydantic.
- Consumer Kafka (un message à la fois) et premier garde-fou (tachycardie, forte fièvre, détresse respiratoire).
- Sauvegarde de l'historique en base et scripts de simulation.
- Pipeline CI avec notification Discord.

**Follow-up 2 (du 9 octobre au 13 novembre) : pipeline complet et supervision**
- **Ingestion** : Mosquitto et pont `mqtt_ingestion.py` (validation, bpm lissé, profil du chien simulé en attendant le backend).
- **Garde-fou V2** : seuils selon le poids, l'âge et la taille, prise en compte de l'activité et de la moyenne du BPM.
- **Alertes** : Critical Handoff sur `critical_alerts_topic` et dans la table `critical_alerts`, lue en SQL par le module IA.
- **Tenue de charge** : consumer par lots avec pool de connexions, commit manuel et DLQ.
- **TimescaleDB** : compression à 7 jours, suppression à 90 jours, agrégat journalier `daily_dog_metrics`, table `ai_insights` préparée.
- **Supervision** : métriques Prometheus (consumer et pont), 2 dashboards Grafana et 8 règles d'alerte, pensés pour surveiller une flotte sans regarder chaque collier.
- **Fiabilité** : volume Postgres corrigé pour conserver les données, 84 tests, schéma d'architecture mis à jour.

**Follow-up 3 (depuis le 13 novembre) : sécurité, alertes, Docker et charge**
- **Sécurité MQTT** : broker Mosquitto sans accès anonyme, droits par compte (`bridge` lit, `iot` publie), mots de passe dans `.env`. Le pont sait aussi se connecter à un broker distant en TLS (`MQTT_HOST`, `MQTT_PORT`, `MQTT_USE_TLS`).
- **Qualité** : `make check` reproduit le CI en local (ruff, format, tests, couverture), seuil de couverture à 90 %, 107 tests (95 % de couverture). Le CI GitHub enchaîne `python / lint-test` et `secret-scan / gitleaks` sur chaque pull request.
- **Alertes Discord** : point de contact Grafana et politique de notification provisionnés, message structuré (statut, gravité, début, fin, détail). Notification réelle reçue.
- **Docker** : le pont MQTT et le consumer tournent désormais dans le Compose, Prometheus les cible par nom de service.
- **Test de charge** : paliers de 100 à 1 000 messages par seconde (30 000 messages), aucune perte, aucun message en DLQ, retard Kafka à 0. La limite n'a pas été atteinte (un seul publieur, un consumer, topic à une partition).
- **Broker IoT** : identifiants reçus, script d'écoute `mqtt_listener.py` pour voir les messages bruts. La connexion à `pawrise-sense.duckdns.org:8883` est bloquée côté broker (coupure pendant la poignée de main TLS), correction attendue de l'équipe IoT.
- **Architecture** : la vraie base (App-DB, Neon) est gérée par le backend, celle de ce dépôt est une base de test. Neon ne supporte que la version Apache-2 de TimescaleDB (ni compression ni agrégat continu) : un TimescaleDB séparé est recommandé.

**Prochaine étape** : récupérer les données réelles du broker IoT dès que son TLS fonctionne, adapter le schéma aux colonnes réelles de la base du backend, brancher la vraie source du profil chien, fixer avec Yassine ses accès à la base et ajuster les seuils d'alerte avec le volume réel.

### Ce qui est fait

- **Infra** : `docker compose up -d` lance PostgreSQL (TimescaleDB + pgvector), Kafka, Mosquitto (MQTT), Adminer, Prometheus et Grafana.
- **Ingestion MQTT → Kafka** : `mqtt_ingestion.py` reçoit les mesures du collier, ajoute un bpm lissé (moyenne mobile) et le profil du chien (poids, âge, gabarit). Ce profil est pour l'instant simulé (`mock_enrich()`, valeurs aléatoires) : la source réelle sera le backend.
- **Validation** : `DogMetric` (Pydantic v2) rejette les valeurs hors bornes.
- **Garde-fou déterministe** : règles fixes, sans IA ni accès base. Les seuils varient selon le gabarit, l'activité et l'état du collier.
- **Alertes** : une mesure critique est publiée sur `critical_alerts_topic` (Critical Handoff) et enregistrée dans la table `critical_alerts` (idempotent), que le module IA de Yassine lit en SQL.
- **Consumer Kafka** : écrit en base par lots (50 messages ou 1 s), commit des offsets après sauvegarde. Les erreurs vont en DLQ (topic Kafka des messages rejetés).
- **TimescaleDB** : hypertable (table partitionnée par période), compression à 7 jours, suppression à 90 jours, agrégat continu `daily_dog_metrics` (vue matérialisée moyenne/min/max par jour et par collier, validée sur stack réelle).
- **Monitoring** : le consumer expose `:8000/metrics` (insérés, DLQ, alertes, durée de lot, lag Kafka = messages en attente) et le pont MQTT `:8001/metrics` (reçus, rejetés, publiés, erreurs Kafka). Prometheus les collecte, Grafana les affiche (dashboards « Pawrise - Santé du pipeline » et « Pawrise - Flotte de colliers ») et déclenche 8 règles d'alerte.
- **pgvector préparé** : table `ai_insights` (`VECTOR(1536)`, index HNSW), vide : réservée au module IA de Yassine.
- **Tests et mocks** : `mock_generator`, `mock_producer`, `test_interceptor` et 107 tests (smoke test e2e ignoré sans stack Docker).

### Hors périmètre (décisions d'architecture)

- `executemany()` conservé plutôt que `COPY` : le micro-batching avec DLQ exige une granularité transactionnelle fine.
- Pas d'assistant IA / LangGraph / RAG dans ce dépôt : réservé au module IA externe de Yassine, qui lira les tables et les alertes.

---

## Lancement en local

### Prérequis

- [uv](https://docs.astral.sh/uv/) : gère l'environnement virtuel et les dépendances. Il télécharge lui-même Python 3.11+ s'il est absent de la machine.
- [Docker](https://docs.docker.com/get-docker/) et Docker Compose : font tourner PostgreSQL (TimescaleDB + pgvector), Kafka et Mosquitto.

### 1. Installation

Depuis la racine du dépôt :

```bash
uv sync
```

Cette commande crée le `.venv` du projet et installe toutes les dépendances.

### 2. Démarrer l'infrastructure

```bash
docker compose up -d
```

Lance PostgreSQL (`5432`), Kafka (`9092`), Mosquitto (`1883`), Adminer (`8080`), Prometheus (`9090`), Grafana (`3000`), ainsi que le pont MQTT et le consumer (conteneurs `pawrise-bridge` et `pawrise-consumer`). Au premier démarrage, `docker/postgres/init.sql` crée les tables (dont `critical_alerts`), l'hypertable, les politiques de compression et de rétention, et l'agrégat continu `daily_dog_metrics`. Sur une base déjà initialisée, le script ne rejoue pas : appliquer la table à la main avec `docker exec -i pawrise-postgres psql -U pawrise -d pawrise_care < docker/postgres/init.sql` (les `IF NOT EXISTS` le rendent sans risque) ou repartir de zéro avec `docker compose down -v`.

La configuration par défaut convient en local. Pour la modifier, copier `.env.example` en `.env` et ajuster les variables.

### 3. Lancer la pipeline

Le pont et le consumer démarrent déjà avec `docker compose up -d`. Ne lancer les commandes ci-dessous que pour les exécuter sur l'hôte, après avoir arrêté les conteneurs (`docker compose stop bridge consumer`), sinon les messages sont traités deux fois.

Chaque commande tourne en continu : l'ouvrir dans son propre terminal, dans cet ordre.

Terminal 1, pont MQTT vers Kafka (réception, enrichissement, validation, publication sur `dog_metrics_topic`) :

```bash
uv run python -m pawrise_data.infrastructure.mqtt_ingestion
```

Terminal 2, consumer Kafka (garde-fou, alertes sur `critical_alerts_topic`, archivage en base) :

```bash
uv run python -m pawrise_data.infrastructure.kafka_consumer
```

### 4. Injecter des données de test

Terminal 3, simulateur de collier : publie des mesures fictives sur Mosquitto.

```bash
uv run python -m pawrise_data.scripts.mock_producer
```

Par défaut, tous les scénarios sont joués dans l'ordre. Options :

```bash
uv run python -m pawrise_data.scripts.mock_producer --scenario rest escape_critical --interval 0.5
```

Scénarios disponibles : `rest`, `walk`, `escape`, `escape_critical`, `critical_rest`, ainsi que leurs variantes `_medium` et `_large`. `--interval` règle le délai entre deux messages, en secondes (1.0 par défaut).

### 5. Vérifier le résultat

Rejouer le garde-fou sur les dernières mesures stockées en base :

```bash
uv run python -m pawrise_data.scripts.test_interceptor
```

Vérifier l'agrégat journalier :

```bash
docker exec pawrise-postgres psql -U pawrise -d pawrise_care -c "CALL refresh_continuous_aggregate('daily_dog_metrics', NULL, NULL);" -c "SELECT * FROM daily_dog_metrics LIMIT 5;""
```

### 6. Monitoring (Prometheus + Grafana)

Le consumer expose ses métriques de santé sur `http://localhost:8000/metrics` (variable `METRICS_PORT`). Prometheus les collecte toutes les 15 s, Grafana les affiche.

| Service | URL | Identifiants par défaut |
|---|---|---|
| Prometheus | http://localhost:9090 | - |
| Grafana | http://localhost:3000 | `admin` / `admin` (`GRAFANA_USER`, `GRAFANA_PASSWORD`) |

Métriques : `pawrise_messages_inserted_total`, `pawrise_messages_dlq_total`, `pawrise_critical_alerts_total`, `pawrise_batch_flush_seconds`, `pawrise_consumer_lag`.

Le pont MQTT expose aussi ses métriques sur `http://localhost:8001/metrics` (variable `BRIDGE_METRICS_PORT`) : `pawrise_mqtt_messages_received_total`, `pawrise_mqtt_messages_rejected_total`, `pawrise_mqtt_messages_published_total`, `pawrise_mqtt_kafka_delivery_errors_total`, `pawrise_mqtt_tracked_collars`.

Grafana est provisionné automatiquement avec deux sources (Prometheus et TimescaleDB) et deux dashboards. Le consumer et le pont tournent dans le Compose : Prometheus les joint par nom de service (`consumer:8000` et `bridge:8001`).

**Surveiller des milliers de colliers : par exception, pas collier par collier.** Personne ne peut regarder chaque collier. Le monitoring répond donc à trois questions, dans cet ordre : le pipeline tourne-t-il, la flotte envoie-t-elle des données, quels colliers méritent un coup d'œil.

| Dashboard | Source | Contenu |
|---|---|---|
| « Pawrise - Santé du pipeline » | Prometheus | débit, lag, DLQ, durée de lot, consumer en ligne |
| « Pawrise - Flotte de colliers » | TimescaleDB | colliers actifs / silencieux (vus sur 24 h, rien depuis 10 min), part de la flotte silencieuse, alertes critiques par période, top 10 colliers en alerte, liste des colliers silencieux, dernières alertes. Pour un collier précis, coller son UUID dans la variable « Collier » : courbes BPM et température. |

Règles d'alerte provisionnées (`docker/grafana/provisioning/alerting/rules.yml`, dossier « Pawrise ») :

| Règle | Condition |
|---|---|
| Consumer hors ligne / Pont MQTT hors ligne | `up < 1` pendant 1 min |
| Lag du consumer élevé | plus de 1000 messages en attente pendant 5 min |
| Messages en DLQ | au moins un message en DLQ sur 5 min |
| Ingestion arrêtée | aucun message collier reçu depuis 10 min |
| Taux de rejet MQTT élevé | plus de 5 % de messages rejetés sur 10 min |
| Colliers silencieux | plus de 20 % de la flotte (vue sur 24 h) muette depuis 10 min |
| Rafale d'alertes critiques | plus de 20 alertes critiques en 5 min |

Les règles s'affichent dans Grafana (Alerting). Les alertes sont envoyées sur Discord : le point de contact `discord-pawrise` et la politique de notification sont provisionnés (`docker/grafana/provisioning/alerting/`). Renseigner `GRAFANA_DISCORD_WEBHOOK` dans `.env` avec l'URL du webhook du salon, puis recréer Grafana (`docker compose up -d grafana`). Les seuils sont des valeurs de départ à ajuster avec le volume réel de la flotte.

### Sécurité du broker MQTT (local et pré-prod)

Mosquitto refuse les connexions anonymes (`allow_anonymous false`) et applique des droits par compte (`docker/mosquitto/acl`) :

| Compte | Qui l'utilise | Droit |
|---|---|---|
| `bridge` | le pont `mqtt_ingestion.py` (Data) | lire `pawrise/+/telemetry`, rien d'autre |
| `iot` | le script de l'équipe IoT / `mock_producer` | publier sur `pawrise/+/telemetry`, ne peut rien lire |

Un compte volé ne permet donc ni d'espionner les mesures (`iot`), ni d'injecter de fausses mesures (`bridge`). Les mots de passe sont hachés dans `docker/mosquitto/passwd` (ignoré par git). Avant le premier `docker compose up -d`, le générer :

```bash
./docker/mosquitto/gen_passwd.sh
```

Les mots de passe sont lus dans le fichier `.env` (ignoré par git) : `MQTT_BRIDGE_PASSWORD` et `MQTT_IOT_PASSWORD`. Sans `.env`, le script utilise des valeurs de développement (`bridge-dev`, `iot-dev`). Les programmes lisent leur compte dans l'environnement :

```bash
set -a; source .env; set +a
MQTT_USERNAME=bridge MQTT_PASSWORD="$MQTT_BRIDGE_PASSWORD" uv run python -m pawrise_data.infrastructure.mqtt_ingestion
MQTT_USERNAME=iot MQTT_PASSWORD="$MQTT_IOT_PASSWORD" uv run python -m pawrise_data.scripts.mock_producer
```

Pour lire un broker distant en TLS (par exemple celui de l'équipe IoT), renseigner dans `.env` `MQTT_HOST`, `MQTT_PORT` (8883), `MQTT_USERNAME`, `MQTT_PASSWORD` et `MQTT_USE_TLS=true` (`MQTT_CA_CERT` seulement pour une autorité privée). Le service `bridge` du Compose les lit et retombe sur le Mosquitto local si elles sont absentes. Pour vérifier la connexion et voir les messages bruts sans passer par le pipeline :

```bash
set -a; source .env; set +a
uv run python -m pawrise_data.scripts.mqtt_listener --max 5
```

Reste à faire avant une vraie pré-prod exposée : chiffrer aussi le Mosquitto local avec TLS (port 8883 et certificat), ne plus publier le port 1883, sécuriser Kafka (`SASL_SSL`) et remplacer les mots de passe par défaut de la base et de Grafana.

### Tests

```bash
make check
```

`make check` enchaîne ruff, la vérification du format, pytest et la couverture (seuil de 90 %), comme le CI GitHub. Pour lancer seulement les tests : `uv run pytest`.

Le smoke test e2e est ignoré tant que la stack Docker n'est pas démarrée (`docker compose up -d`).

### Arrêter

```bash
docker compose down
```

Ajouter `-v` pour supprimer aussi les données de la base.
