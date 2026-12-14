# TP Kafka avec Spring Boot

Une requête `POST /commandes` publie un objet `Commande` en JSON dans Kafka. L’identifiant sert de clé. Le consommateur mail et les deux consommateurs stock s’exécutent dans la même application pour la démonstration.

| Groupe | Consommateurs | Comportement |
| --- | --- | --- |
| `stock-group` | Stock 1 et Stock 2 | Les deux consommateurs se partagent les trois partitions. Un seul traite chaque commande dans ce groupe. |
| `mail-group` | Mail | Ce groupe lit les trois partitions indépendamment et simule un courriel dans les logs. |

L’API répond `202 Accepted` après confirmation de la publication par le broker. Le traitement stock et la simulation du courriel se poursuivent indépendamment. Une commande incomplète ou une quantité inférieure à 1 reçoit `400`. Une erreur de publication Kafka reçoit `503`.

## 1. Démarrer Kafka avec Docker Compose

Ouvrir Docker Desktop et exécuter ces commandes depuis le dossier `kafkaBroker`.

```bash
docker compose up -d --wait
docker compose ps
```

Le fichier `compose.yaml` utilise les images Confluent 7.5.0 du sujet. Kafka contacte ZooKeeper sur le réseau Compose via `zookeeper:2181`. L’application et Postman tournent sur le Mac. L’application se connecte à Kafka sur `localhost:9092` et Postman contacte l’API sur `localhost:8081`. Les outils exécutés dans le conteneur Kafka utilisent `kafka:29092`. [Configuration Docker de Confluent Platform 7.5](https://docs.confluent.io/platform/7.5/installation/docker/config-reference.html)

## 2. Démarrer l’application Java

Dans IntelliJ IDEA, ouvrir `pom.xml`, choisir le JDK 17 ou supérieur, puis lancer `KafkaBrokerApplication`. Spring crée le topic `commandes` avec trois partitions et un réplica sur le broker unique.

Avec Maven dans le Terminal, on peut aussi lancer le projet depuis le même dossier.

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 17)
mvn spring-boot:run
```

Attendre que les groupes stock et mail aient reçu leurs partitions. Dans Docker, les commandes de la section 4 affichent l’affectation.

## 3. Envoyer une commande

Dans Postman, sélectionner **POST**, saisir `http://localhost:8081/commandes`, puis choisir **Body → raw → JSON** et saisir ce document.

```json
{"id":"1","produit":"PC Portable","quantite":10}
```

Le même test dans le Terminal se lance avec cette commande.

```bash
curl -i http://localhost:8081/commandes \
  -H 'Content-Type: application/json' \
  -d '{"id":"1","produit":"PC Portable","quantite":10}'
```

Vérifier la réponse `202` et les logs pour cet identifiant.

- Le producteur affiche la partition et l’offset confirmés par Kafka.
- Stock 1 ou Stock 2 affiche le traitement et la partition reçue.
- Mail affiche une simulation d’envoi pour la même commande.

Pour observer la répartition, envoyer une série de clés distinctes.

```bash
for id in 2 3 4 5 6 7 8 9; do
  curl -sS -w ' (HTTP %{http_code})\n' http://localhost:8081/commandes \
    -H 'Content-Type: application/json' \
    -d "{\"id\":\"$id\",\"produit\":\"PC Portable\",\"quantite\":10}"
done
```

Deux clés différentes peuvent tomber dans la même partition. La répartition se vérifie en comparant les partitions affichées par les deux consommateurs stock. Renvoyer un identifiant déjà utilisé permet de constater que sa partition reste la même tant que le nombre de partitions et la stratégie de partitionnement restent stables.

## 4. Inspecter le topic et les groupes

Lancer ces commandes avec l’application active.

```bash
docker compose exec kafka kafka-topics --bootstrap-server kafka:29092 \
  --describe --topic commandes

docker compose exec kafka kafka-consumer-groups --bootstrap-server kafka:29092 \
  --describe --group stock-group --members --verbose

docker compose exec kafka kafka-consumer-groups --bootstrap-server kafka:29092 \
  --describe --group stock-group

docker compose exec kafka kafka-consumer-groups --bootstrap-server kafka:29092 \
  --describe --group mail-group
```

La première commande affiche trois partitions et un réplica. L’affectation de `stock-group` affiche deux membres et trois partitions, typiquement deux pour un membre et une pour l’autre. Les deux dernières commandes affichent les offsets du groupe et le retard (`LAG`) par partition. L’ordre des messages s’observe à l’intérieur d’une partition. Chaque groupe avance avec ses propres offsets, et les messages restent dans Kafka selon la politique de rétention.

## 5. Démonstration sans Docker

Télécharger et extraire [Apache Kafka 3.5.1 pour Scala 2.13](https://archive.apache.org/dist/kafka/3.5.1/kafka_2.13-3.5.1.tgz). Dans le dossier extrait, démarrer ZooKeeper et Kafka dans deux terminaux. Choisir d’abord le JDK 17 dans les deux terminaux avec `export JAVA_HOME=$(/usr/libexec/java_home -v 17)`.

Premier terminal, pour ZooKeeper.

```bash
bin/zookeeper-server-start.sh config/zookeeper.properties
```

Deuxième terminal, pour Kafka. Les deux options de lancement publient l’adresse locale du broker et limitent l’écoute à la boucle locale.

```bash
bin/kafka-server-start.sh config/server.properties \
  --override listeners=PLAINTEXT://127.0.0.1:9092 \
  --override advertised.listeners=PLAINTEXT://localhost:9092
```

Lancer ensuite l’application comme à la section 2. Pour les commandes de la section 4, remplacer `docker compose exec kafka kafka-topics` par `bin/kafka-topics.sh`, et `docker compose exec kafka kafka-consumer-groups` par `bin/kafka-consumer-groups.sh`. Utiliser `localhost:9092` à la place de `kafka:29092`.

Pour arrêter la démonstration, interrompre l’application avec **Ctrl+C**. Avec Docker, exécuter ensuite `docker compose down`. En mode natif, arrêter le broker puis ZooKeeper avec **Ctrl+C**.

## Choix d’implémentation

- Le projet compile avec Java 17, qui respecte le prérequis de l’énoncé. Le modèle `Commande` est un `record` Java.
- Spring Boot 4.1.2 utilise ici les sérialiseurs Spring Kafka pour Jackson 3. Le consommateur désérialise vers le type `Commande` configuré et ignore les en-têtes qui proposeraient un autre type. [Sérialisation Spring Kafka](https://docs.spring.io/spring-kafka/reference/kafka/serdes.html)
- L’acquittement du producteur précède la réponse HTTP. Les offsets des consommateurs sont validés après traitement de chaque message.

## Résultats vérifiés

Avec Apache Kafka 3.5.1, ZooKeeper et Java 17 lancés directement sur macOS, l’API a confirmé dix publications. Le groupe stock a traité les dix messages en répartissant les partitions entre Stock 1 et Stock 2, et le groupe mail a reçu les mêmes dix messages. La clé `1`, envoyée deux fois, est restée dans la même partition. Les réponses `400` et `503` ont aussi été vérifiées. La configuration Docker Compose a été validée avec `docker compose config`.
