# FastFood.ma · Jalon 1

Écosystème Big Data 2 · EMSI · 2026–2027  
Aymane Sebbagh · 5SDIA G7

Le Jalon 1 couvre les parties 1 à 4. Le générateur fourni alimente l'historique en mode fichier. Kafka est déployé pour vérifier le topic `orders` à trois partitions.

## Prérequis et lancement

Docker Compose v2 ou compatible, des conteneurs Linux et une connexion aux registres d'images, à GitHub, à PyPI, à Spark Packages et à Maven Central pour la construction initiale. Allouer environ 8 Go de mémoire à Docker. Exécuter les commandes depuis le dossier qui contient `docker-compose.yml`.

La construction de l'image de stockage récupère les binaires MinIO Community et `mc` depuis leurs releases GitHub officielles et vérifie leurs SHA-256. Les identifiants de démonstration servent aux services liés à l'interface locale.

```sh
docker compose up -d --build
docker compose ps -a
```

Les services `kafka-init` et `mc` créent le topic et le bucket, puis se terminent normalement.

| Interface | Adresse |
| --- | --- |
| Spark Master | http://localhost:8080 |
| Spark History Server (applications terminées) | http://localhost:18080 |
| Spark UI (application en cours) | http://localhost:4040 |
| MinIO | http://localhost:9001 · `fastfood` / `fastfood-local-2026` |
| JupyterLab | http://localhost:8888/lab?token=fastfood-jalon1 |

## Partie 1 · Mise en place du cluster et positionnement

Vérifier que le Master affiche deux Workers `ALIVE` et que le bucket `lake` est présent dans MinIO.

```sh
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic orders
docker compose exec jupyter /opt/spark/bin/spark-submit partie_1_cluster.py
```

## Partie 2 · Traitement batch avec SparkCore (RDD)

```sh
docker compose exec jupyter mkdir -p artifacts
docker compose exec jupyter python3 producer.py --mode file --n 50000 --output artifacts/orders_history.jsonl
docker compose run --rm mc upload
docker compose exec jupyter /opt/spark/bin/spark-submit partie_2_rdd.py
```

Les commandes livrées sont dédoublonnées par identifiant avant l'agrégation. Les sommes sont effectuées en centimes de MAD. Dans Spark History Server, ouvrir l'application de la Partie 2 et un job `P2 CA par ville` pour le DAG et les stages.

## Partie 3 · Spark SQL et DataFrames

```sh
docker compose exec jupyter /opt/spark/bin/spark-submit partie_3_dataframes.py
docker compose run --rm mc list
```

Silver conserve les quatre statuts et une seule ligne par couple `order_id, status`. La jointure externe gauche préserve les événements dont le restaurant est absent du référentiel. Le répertoire Silver est réécrit en Parquet partitionné par ville. Le plan intégral est généré dans `artifacts/partie_3_explain.txt`. Pour le DAG, ouvrir un job de CA DataFrame de la Partie 3 dans Spark History Server.

## Partie 4 · Analyse de graphes avec GraphX et GraphFrames

```sh
docker compose exec jupyter /opt/spark/bin/spark-submit partie_4_graphframes.py
```

La dépendance `graphframes:graphframes:0.8.3-spark3.5-s_2.12` est installée dans l'image du Driver et le JAR est distribué aux Executors. Une arête regroupe les livraisons d'un client à un restaurant du référentiel. Le volume partagé `spark-checkpoints` donne accès aux checkpoints du graphe depuis les deux Workers. `connectedComponents` utilise le moteur GraphX pour éviter la croissance du plan SQL itératif observée avec la mémoire du Driver de ce cluster. Les scripts enregistrent leurs résultats structurés dans `artifacts/`.

Le répertoire [resultats](resultats) contient le [plan de jointure](resultats/explain_jointure.txt) et le [CA calculé par restaurant avec aggregateMessages](resultats/ca_restaurants_graphframes.csv), issus de l'exécution du jalon.

Les commandes `docker compose exec` ci-dessus s'utilisent également depuis un terminal Jupyter si la commande est exécutée directement dans le conteneur sans le préfixe `docker compose exec jupyter`. Pour arrêter l'environnement en conservant les volumes, utiliser `docker compose down`.
