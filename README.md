# AP3 — Event Driven Architecture : KAFKA

**Systèmes Distribués et DevOps** — Master M2 II-BDCC 2025/2026
**Auteur :** Oussama Dahir

## Description

Microservice Spring Boot qui démontre une architecture événementielle avec **Apache Kafka** + **Spring Cloud Stream** + **Kafka Streams** :

- **Producer** : un endpoint REST `/publish` qui publie un `PageEvent` sur un topic configurable.
- **Consumer** : `pageEventConsumer` (functional bean) qui consomme les événements depuis `T2`.
- **Supplier** : `pageEventSupplier` qui génère des événements automatiquement vers `T3` (poller 200 ms).
- **Stream processing** : `kStreamFunction` filtre les événements (duration > 100 ms), regroupe par nom de page, compte sur une fenêtre glissante de 5 s → `T4` + state store interrogeable `count-store`.
- **Analytics temps réel** : endpoint `/analytics` (SSE) qui interroge le state store toutes les secondes et renvoie le nombre de visites par page.
- **UI temps réel** : `static/index.html` qui consomme le flux SSE et trace les graphiques.

## Topologie des topics

```
HTTP /publish  ──streamBridge──▶  <topic param>
pageEventSupplier (auto)        ──▶  T3
pageEventConsumer               ──◀  T2
kStreamFunction                 ──◀  T3  ──▶  T4   + state store "count-store"
```

## Étapes du sujet

| Étape | État |
|---|---|
| Télécharger Kafka | docs/external |
| Démarrer Zookeeper + Kafka-server | via `compose.yml` (Docker) |
| Tester avec `kafka-console-producer/consumer` | manuel, CLI |
| Producer REST controller | ✅ `PageEventController.publish` |
| Consumer Kafka | ✅ `pageEventConsumer` |
| Supplier Kafka | ✅ `pageEventSupplier` (poller 200 ms) |
| Stream Data Analytics temps réel | ✅ `kStreamFunction` + state store |
| App web temps réel | ✅ `static/index.html` + SSE `/analytics` |

## Stack technique

- **Java 21** + Spring Boot 3.x
- **Spring Cloud Stream** (binder Kafka + Kafka Streams)
- **Apache Kafka** 3.x + KRaft (mode sans Zookeeper, via Docker compose)
- Maven (`mvnw`)

## Lancement

### 1. Démarrer le broker Kafka

```bash
docker compose up -d
```

(Le `compose.yml` lance un broker Kafka en mode KRaft, exposé sur `localhost:9092`.)

### 2. Démarrer l'application Spring

```bash
./mvnw spring-boot:run
```

L'app écoute sur **http://localhost:8080**.

### 3. Tester

- **Publier un événement** :
  ```bash
  curl "http://localhost:8080/publish?name=home&topic=T2"
  ```
- **Voir les analytics en SSE** :
  ```bash
  curl -N "http://localhost:8080/analytics"
  ```
- **UI temps réel** : ouvrir `http://localhost:8080/index.html`

### 4. Console Kafka

```bash
docker exec -it <kafka-container> kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic T4 --from-beginning
```

## Structure

```
src/main/java/ma/enset/kafkaspring/
├── KafkaSpringApplication.java
├── events/
│   └── PageEvent.java                       # record(name, user, date, duration)
├── controllers/
│   └── PageEventController.java             # /publish + /analytics (SSE)
└── handlers/
    └── PageEventHandler.java                # Consumer, Supplier, KStreamFunction
src/main/resources/
├── application.properties                   # Bindings Cloud Stream
└── static/
    └── index.html                            # Dashboard temps réel
compose.yml                                   # Kafka broker KRaft
```
