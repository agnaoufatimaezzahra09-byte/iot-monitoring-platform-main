
# Système distribué de gestion des alertes et des notifications

## 1. Introduction

Ce module fait partie du projet de plateforme distribuée de supervision
et d'alerte des convoyeurs industriels dans les sites miniers basée
sur l'Internet des objets (IoT).

Son objectif est de détecter automatiquement les anomalies provenant
des équipements industriels, de gérer le cycle de vie des alertes
et de notifier les responsables lorsqu'une situation critique est détectée.

Le système repose sur une architecture distribuée utilisant Apache Kafka,
PostgreSQL, Python et Docker.

### Objectifs principaux

- Détecter les anomalies de température et d'humidité.
- Gérer automatiquement le cycle de vie des alertes.
- Générer des notifications lors du passage à un état critique.
- Limiter les notifications répétitives.
- Assurer la persistance des événements.
- Gérer les erreurs et les interruptions des services.
- Garantir la traçabilité des traitements.
- Permettre la communication asynchrone entre les microservices.

---

## 2. Architecture distribuée

Le module repose sur trois composants principaux :

- Alert Consumer
- Outbox Publisher
- Notification Consumer

Ces composants sont exécutés dans des conteneurs Docker distincts
et communiquent principalement à travers Kafka et PostgreSQL.

### 2.1. Schéma d'architecture

```mermaid
flowchart TD
    A[Simulateur IoT] --> B[Ingestion API - FastAPI]
    B --> C[Kafka - telemetry.raw]

    C --> D[Storage Consumer]
    C --> E[Alert Consumer]

    D --> F[(PostgreSQL - telemetry)]
    E --> G[(PostgreSQL - alerts)]
    E --> H[(PostgreSQL - notification_outbox)]

    H --> I[Outbox Publisher]
    I --> J[Kafka - alerts.critical]

    J --> K[Notification Consumer]

    K --> L[SMTP - Email]
    K --> M[(notification_history)]
    K --> N[Kafka - alerts.critical.dlq]

    F --> O[Dashboard]
```

### 2.2. Technologies utilisées

| Technologie | Rôle |
|---|---|
| Python | Développement des microservices |
| Apache Kafka | Communication asynchrone |
| PostgreSQL | Persistance des données et des événements |
| FastAPI | Ingestion des données IoT |
| Docker | Conteneurisation des services |
| Docker Compose | Orchestration locale |
| SMTP | Envoi des notifications par email |
| Streamlit | Visualisation des données |
| Pytest | Tests automatisés |
| Git et GitHub | Gestion des versions et collaboration |

---

## 3. Alert Consumer

### 3.1. Rôle

Alert Consumer est un microservice chargé de consommer les données
du topic Kafka `telemetry.raw` et de détecter les anomalies industrielles.

Il utilise un groupe de consommateurs indépendant nommé
`alert-consumer`.

Cette indépendance permet au Storage Consumer et à l'Alert Consumer
de traiter les mêmes événements pour des objectifs différents.

### 3.2. Détection des anomalies

Deux types d'anomalies sont pris en charge :

- TEMPERATURE : température excessive.
- HUMIDITY : humidité excessive.

Les seuils utilisés dans le prototype sont les suivants :

| Niveau | Température | Humidité |
|---|---|---|
| NORMAL | T < 70 °C | H < 70 % |
| WARNING | 70 <= T < 85 °C | 70 <= H < 85 % |
| CRITICAL | T >= 85 °C | H >= 85 % |

Ces seuils sont utilisés à des fins de simulation pédagogique.
Ils ne constituent pas des normes de sécurité industrielle.

### 3.3. Cycle de vie des alertes

```mermaid
stateDiagram-v2
    [*] --> NORMAL
    NORMAL --> WARNING
    NORMAL --> CRITICAL
    WARNING --> CRITICAL
    CRITICAL --> WARNING
    WARNING --> RESOLVED
    CRITICAL --> RESOLVED
    RESOLVED --> [*]
```

Lorsqu'une anomalie est détectée, une alerte est créée avec
le statut ACTIVE.

Si l'anomalie persiste, l'alerte existante est mise à jour.

Lorsque les mesures reviennent à un niveau normal, l'alerte
est automatiquement clôturée avec le statut RESOLVED.

L'historique des alertes est conservé dans PostgreSQL.

### 3.4. Prévention des doublons

Le traitement des messages Kafka repose sur la table
`alert_processed_messages`.

Chaque message traité est identifié par :

- Le topic Kafka.
- Le numéro de partition.
- L'offset du message.

Cette identification permet d'éviter de traiter plusieurs fois
un même message Kafka.

L'offset est validé après la réussite de la transaction PostgreSQL.

---

## 4. Transactional Outbox Pattern

### 4.1. Problématique

La création d'une alerte dans PostgreSQL et la publication
d'un événement dans Kafka sont deux opérations distinctes.

Une panne entre ces opérations peut provoquer une incohérence.

Par exemple, une alerte critique peut être enregistrée dans
PostgreSQL sans que sa notification soit publiée dans Kafka.

### 4.2. Solution

Le Transactional Outbox Pattern permet d'enregistrer l'alerte
et son événement de notification dans une même transaction
PostgreSQL.

```mermaid
flowchart TD
    A[Détection d'une anomalie critique] --> B[Transaction PostgreSQL]
    B --> C[Création ou mise à jour de l'alerte]
    B --> D[Insertion dans notification_outbox]
    C --> E[COMMIT]
    D --> E
    E --> F[Outbox Publisher]
    F --> G[Kafka - alerts.critical]
```

Si la transaction échoue, les modifications sont annulées.

Si la transaction réussit, l'événement reste disponible dans
la table Outbox jusqu'à sa publication.

### 4.3. Déclenchement des notifications

Une notification est générée uniquement lors d'une transition
vers le niveau CRITICAL.

| Transition | Notification |
|---|---|
| NORMAL vers WARNING | Non |
| NORMAL vers CRITICAL | Oui |
| WARNING vers CRITICAL | Oui |
| CRITICAL vers CRITICAL | Non |
| CRITICAL vers WARNING | Non |
| CRITICAL vers NORMAL | Non |

Une nouvelle transition vers CRITICAL après un retour à WARNING
ou NORMAL peut générer un nouvel événement.

Cette logique évite de générer une notification pour chaque
mesure critique successive.

### 4.4. Structure de la table notification_outbox

| Colonne | Type | Description |
|---|---|---|
| event_id | UUID | Identifiant unique de l'événement |
| alert_id | BIGINT | Référence vers l'alerte |
| payload | JSONB | Contenu de l'événement |
| status | VARCHAR | PENDING ou PUBLISHED |
| created_at | TIMESTAMPTZ | Date de création |
| published_at | TIMESTAMPTZ | Date de publication |

---

## 5. Outbox Publisher

### 5.1. Rôle

Outbox Publisher est un microservice indépendant chargé
de publier les événements enregistrés dans la table
`notification_outbox`.

Il communique avec PostgreSQL et Apache Kafka.

### 5.2. Fonctionnement

1. Rechercher les événements ayant le statut PENDING.
2. Verrouiller les événements sélectionnés.
3. Publier les événements dans le topic `alerts.critical`.
4. Attendre la confirmation de Kafka.
5. Mettre à jour leur statut vers PUBLISHED.
6. Répéter périodiquement le traitement.

Le verrouillage PostgreSQL utilise :

```sql
FOR UPDATE SKIP LOCKED
```

Ce mécanisme permet d'éviter que plusieurs instances du Publisher
sélectionnent simultanément les mêmes lignes.

### 5.3. Gestion des pannes

En cas d'échec de publication, la transaction PostgreSQL
est annulée et les événements restent disponibles pour
une tentative ultérieure.

Le Publisher utilise un producteur Kafka avec idempotence activée.

Une republication reste néanmoins possible en cas de panne
entre la confirmation Kafka et la validation de la transaction
PostgreSQL.

Le Notification Consumer utilise donc un mécanisme supplémentaire
d'idempotence.

---

## 6. Notification Consumer

### 6.1. Rôle

Notification Consumer consomme les événements critiques
du topic Kafka `alerts.critical`.

Il valide les événements, prépare les emails et gère leur
traitement en fonction du mode d'exécution.

### 6.2. Structure du service

```text
services/notification_consumer/
    __init__.py
    main.py
    validation.py
    processor.py
    repository.py
    email_sender.py
    templates.py
    dlq.py
```

| Fichier | Responsabilité |
|---|---|
| main.py | Consommation Kafka et orchestration |
| validation.py | Validation des événements |
| processor.py | Retry et traitement idempotent |
| repository.py | Persistance et verrouillage PostgreSQL |
| email_sender.py | Communication SMTP |
| templates.py | Génération des emails texte et HTML |
| dlq.py | Gestion des messages invalides |

### 6.3. Validation des événements

Chaque événement contient notamment :

- event_id
- alert_id
- device_id
- alert_type
- previous_severity
- severity
- value
- threshold
- recorded_at

Le service vérifie les champs obligatoires, leurs types,
la cohérence des valeurs et la validité de l'identifiant UUID.

La clé Kafka doit correspondre à l'identifiant de l'événement.

### 6.4. Notification par email

Les emails sont générés dynamiquement en fonction
du type d'anomalie.

Exemples de sujets :

```text
[ALERTE CRITIQUE] Température - convoyeur-01
[ALERTE CRITIQUE] Humidité - convoyeur-01
```

Le contenu présente notamment :

- L'équipement concerné.
- Le type d'anomalie.
- Le niveau de criticité.
- La valeur mesurée.
- Le seuil critique.
- La date de l'événement.
- L'identifiant unique de l'événement.

Les emails sont disponibles en version texte et HTML.

### 6.5. Modes d'exécution

#### Mode Dry Run

Le service prépare la notification sans envoyer
réellement d'email.

Ce mode est activé par défaut afin de faciliter les tests.

Le résultat SIMULATED est affiché dans les logs.

#### Mode SMTP réel

Le service utilise un serveur SMTP pour envoyer
les notifications.

La connexion utilise STARTTLS.

Les identifiants SMTP sont fournis par des variables
d'environnement et ne doivent pas être enregistrés dans Git.

Les modes réel et Dry Run utilisent des groupes Kafka distincts.

---

## 7. Fiabilité du système

### 7.1. Retry Mechanism

Lorsqu'un envoi SMTP échoue, le service peut effectuer
plusieurs tentatives.

Configuration par défaut :

- Nombre maximal de tentatives : 3.
- Délai entre les tentatives : 5 secondes.

Lorsque toutes les tentatives sont épuisées, la notification
est enregistrée avec le statut FAILED.

### 7.2. Idempotence

Chaque notification est identifiée par un UUID unique.

Avant de procéder à l'envoi réel, le service consulte
la table `notification_history`.

Si l'événement est déjà enregistré avec le statut SENT
ou FAILED, il n'est pas retraité.

Ce mécanisme limite les envois répétitifs lorsqu'un événement
Kafka est reçu plusieurs fois.

### 7.3. Verrouillage concurrent

Le service utilise les verrous consultatifs PostgreSQL :

```sql
pg_try_advisory_lock(...)
pg_advisory_unlock(...)
```

Ces verrous empêchent plusieurs consommateurs de traiter
simultanément le même identifiant d'événement.

### 7.4. Historique des notifications

| Colonne | Type | Description |
|---|---|---|
| event_id | UUID | Identifiant unique |
| status | VARCHAR | PENDING, SENT ou FAILED |
| attempts | INTEGER | Nombre de tentatives |
| last_error | TEXT | Dernière erreur enregistrée |
| created_at | TIMESTAMPTZ | Date de création |
| sent_at | TIMESTAMPTZ | Date d'envoi |

Le mode Dry Run ne réalise pas d'envoi SMTP réel
et n'alimente pas cet historique comme un envoi réel.

### 7.5. Validation des offsets Kafka

Le Notification Consumer utilise la validation manuelle
des offsets.

Pour les notifications réelles, l'offset est validé
après l'obtention d'un statut terminal SENT ou FAILED.

Pour les notifications simulées, il est validé après
la réussite de la simulation.

Pour les messages invalides, il est validé après
la confirmation de leur publication dans la DLQ.

---

## 8. Dead Letter Queue (DLQ)

### 8.1. Objectif

La Dead Letter Queue permet d'isoler les messages invalides
afin qu'ils ne bloquent pas définitivement le traitement
des messages suivants.

Le topic utilisé est :

```text
alerts.critical.dlq
```

### 8.2. Informations conservées

- Topic source.
- Partition source.
- Offset source.
- Clé originale encodée en Base64.
- Valeur originale encodée en Base64.
- Type d'erreur.
- Message d'erreur.
- Date de l'échec.

L'encodage Base64 permet de conserver les données binaires
originales. Il ne constitue pas un chiffrement.

### 8.3. Gestion d'une panne de la DLQ

Si la publication dans la DLQ échoue, l'offset du message
source n'est pas validé.

Le message reste donc disponible pour un traitement ultérieur.

Un test d'intégration a confirmé qu'après la création du topic
DLQ manquant et le redémarrage manuel du consommateur,
le message initial a été récupéré sans nouvelle publication
dans le topic source.

Les échecs SMTP définitifs sont enregistrés avec le statut FAILED
dans notification_history. Ils ne sont pas automatiquement
transférés vers cette DLQ.

---

## 9. Configuration et déploiement

### 9.1. Variables d'environnement

Créer localement un fichier `.env` à la racine de l'application.

Exemple de configuration sans identifiants réels :

```env
NOTIFICATION_DRY_RUN=true
NOTIFICATION_MOCK_MODE=false
NOTIFICATION_MAX_ATTEMPTS=3
NOTIFICATION_RETRY_DELAY=5

SMTP_HOST=smtp.gmail.com
SMTP_PORT=587
SMTP_USERNAME=
SMTP_PASSWORD=
SMTP_RECIPIENT=

KAFKA_ALERT_DLQ_TOPIC=alerts.critical.dlq
```

Le fichier `.env` est exclu de Git et du contexte
de construction Docker.

Le mode réel nécessite une configuration SMTP valide.

Ne jamais publier les mots de passe ou les identifiants
confidentiels dans le dépôt GitHub.

### 9.2. Démarrage des services

Depuis le répertoire contenant compose.yaml :

```bash
docker compose up -d --build
```

Vérifier les conteneurs :

```bash
docker compose ps
```

Les topics Kafka nécessaires doivent être disponibles
avant le traitement des événements.

### 9.3. Consultation des logs

```bash
docker compose logs -f alert-consumer
```

```bash
docker compose logs -f outbox-publisher
```

```bash
docker compose logs -f notification-consumer
```

### 9.4. Accès aux interfaces

- API Ingestion : http://localhost:8000
- Dashboard : http://localhost:8501

### 9.5. Base PostgreSQL existante

Le fichier database/init.sql initialise le schéma
lors de la première création de la base.

Pour une base existante, les nouvelles tables doivent
être ajoutées par une procédure de migration adaptée.

La suppression des volumes Docker n'est pas nécessaire
pour mettre à jour le schéma.

---

## 10. Tests et validation

### 10.1. Tests automatisés

La suite complète du projet a été exécutée dans Docker
avec Python 3.12 et les tests d'intégration PostgreSQL activés.

Résultat obtenu :

```text
47 passed
```

Les tests couvrent notamment :

- Détection des anomalies.
- Validation des données IoT.
- Simulation des scénarios industriels.
- Transactional Outbox.
- Gestion des transitions critiques.
- Idempotence.
- Verrouillage concurrent.
- Retry Mechanism.
- Historique des notifications.
- Dead Letter Queue.

Les tests d'intégration utilisent une base PostgreSQL
distincte nommée `iot_monitoring_mock`.

### 10.2. Exécution des tests

Construire l'image de test :

```bash
docker build --target test -t iot-monitoring-test:local .
```

Exécuter les tests avec la base de test initialisée :

```bash
docker run --rm --network iot-monitoring-platform-main_default -e RUN_DB_TESTS=1 -e POSTGRES_DSN="postgresql://iot:iot@postgres:5432/iot_monitoring_mock" iot-monitoring-test:local python -m pytest -v
```

Le nom du réseau Docker doit être adapté si le nom
du projet Compose est différent.

Ne pas exécuter les tests d'intégration sur la base
principale contenant les données de supervision.

### 10.3. Scénario normal

```bash
docker compose exec ingestion python -m scripts.simulate_telemetry --scenario normal --devices 3 --interval 1 --count 15 --seed 42
```

Résultats obtenus :

- 15 mesures envoyées et stockées.
- 3 convoyeurs supervisés.
- Aucune nouvelle notification critique.

### 10.4. Scénario de surchauffe moteur

```bash
docker compose exec ingestion python -m scripts.simulate_telemetry --scenario motor_overheat --devices 3 --interval 1 --count 36 --seed 42
```

Résultats obtenus :

- 36 mesures stockées.
- 12 mesures par convoyeur.
- Température maximale : 100 °C.
- 4 mesures critiques pour convoyeur-01.
- Une seule notification simulée.
- Événement Outbox publié avec succès.

### 10.5. Retour à la normale

```bash
docker compose exec ingestion python -m scripts.simulate_telemetry --scenario normal --devices 3 --interval 1 --count 3 --seed 42
```

Résultat obtenu :

L'alerte de température est automatiquement passée
du statut ACTIVE au statut RESOLVED.

L'historique de l'alerte a été conservé.

### 10.6. Scénario d'humidité excessive

```bash
docker compose exec ingestion python -m scripts.simulate_telemetry --scenario excessive_humidity --devices 3 --interval 1 --count 36 --seed 42
```

Résultats obtenus :

- 36 mesures stockées.
- Humidité maximale : 95 %.
- 3 mesures critiques pour convoyeur-01.
- Une seule notification simulée.
- Événement Outbox publié avec succès.

### 10.7. Synthèse des tests End-to-End

| Scénario | Mesures | Notifications |
|---|---:|---:|
| Normal | 15 | 0 |
| Surchauffe moteur | 36 | 1 |
| Retour à la normale | 3 | 0 |
| Humidité excessive | 36 | 1 |
| Total | 90 | 2 |

Les 90 nouvelles mesures ont été traitées durant
la campagne de validation.

### 10.8. Validation Kafka

Les offsets finaux observés sont :

| Consumer Group | Somme des offsets | Lag |
|---|---:|---:|
| storage-consumer | 139 | 0 |
| alert-consumer | 139 | 0 sur les partitions utilisées |
| notification-consumer-dry-run | 6 | 0 |

Ces offsets incluent les événements antérieurs
à la campagne de validation.

La partition vide sans offset enregistré dans
alert-consumer ne contenait aucun message en attente.

### 10.9. Test SMTP réel

Un test SMTP isolé a été réalisé avec un topic Kafka
et une base PostgreSQL de test.

Résultats :

- Email accepté par le serveur SMTP.
- Email HTML reçu dans la boîte de réception du destinataire,
  initialement classé dans les courriers indésirables.
- Statut SENT enregistré dans PostgreSQL.
- Une seule tentative nécessaire.
- Aucun nouvel envoi observé dans les logs lors de la
  republication du même événement.
- Idempotence conservée après un redémarrage normal du service.

### 10.10. Tests de récupération après panne

Les tests ont également confirmé :

- La conservation des événements PENDING lorsque
  Outbox Publisher est arrêté.
- Leur publication après le redémarrage du Publisher.
- L'isolation des messages Kafka invalides dans la DLQ.
- La poursuite du traitement des messages valides.
- La récupération d'un message après une panne de publication
  vers la DLQ et un redémarrage manuel du consommateur.

### 10.11. Validation du Dashboard

Le Dashboard actuel affiche correctement les dernières
mesures des trois convoyeurs.

Les valeurs affichées correspondent aux données PostgreSQL.

La visualisation avancée des alertes et des notifications
reste à intégrer dans la version finale du Dashboard.

---

## 11. Limites et améliorations futures

### 11.1. Limites actuelles

- Les seuils industriels sont simulés et doivent être adaptés
  à des équipements réels.
- La configuration Kafka locale utilise un seul broker.
- PostgreSQL constitue une dépendance partagée entre services.
- Une republication Kafka peut se produire après certaines pannes.
- SMTP ne garantit pas un envoi exactement une fois.
- Une panne entre l'acceptation SMTP et l'enregistrement SENT
  peut entraîner une nouvelle tentative d'envoi.
- L'acceptation SMTP ne garantit pas le classement de l'email
  dans la boîte de réception principale.
- Les notifications FAILED nécessitent une procédure de reprise.
- Le traitement des mesures anciennes ou reçues dans le désordre
  nécessite des mécanismes supplémentaires.

### 11.2. Améliorations possibles

- Déploiement Kafka avec plusieurs brokers.
- Réplication et haute disponibilité de PostgreSQL.
- Supervision des services avec Prometheus et Grafana.
- Gestion centralisée des secrets.
- Mise en place de migrations de base de données.
- Configuration dynamique des seuils par équipement.
- Interface de consultation des notifications.
- Procédure contrôlée de retraitement des messages DLQ.
- Tests de charge et mesures de latence.
- Gestion des événements reçus dans le désordre.

---

## 12. Conclusion

Le module de gestion des alertes et des notifications permet
de détecter automatiquement les anomalies industrielles et
de générer des notifications adaptées aux situations critiques.

L'utilisation du Transactional Outbox Pattern, de Kafka,
du Retry Mechanism, de l'idempotence et de la Dead Letter Queue
améliore la fiabilité et la traçabilité des traitements.

Les tests automatisés et les scénarios End-to-End ont permis
de valider le fonctionnement du prototype, ainsi que plusieurs
mécanismes de récupération après panne.

Cette architecture constitue une base extensible pour une
plateforme distribuée de supervision des équipements industriels.
