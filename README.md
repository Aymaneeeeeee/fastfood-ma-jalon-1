# FastFood.ma · Projet complet — parties 1 à 6

Les deux jalons sont implémentés : batch RDD, SQL, graphes, Kafka Structured Streaming, Silver Parquet, trois types de fenêtres et Gold Delta Lake. L'application comporte six vues, dont Streaming & Gold et Graphes, alimentées par les métriques Spark réelles dans `artifacts/`.

Le dépôt conserve son nom historique ; le périmètre actuel couvre le projet complet. Consulter le [parcours de soutenance de dix minutes](docs/demo.md).

## Streaming — parties 5 et 6

Après le démarrage du cluster décrit ci-dessous, utiliser trois terminaux :

```sh
# Terminal 1 : producteur réel, ~20 événements/seconde
docker compose exec jupyter python3 producer.py --mode kafka --bootstrap kafka:9092 --rate 20
# Terminal 2 : console brute, Bronze, comptes ville/statut, watermark
docker compose exec jupyter sh run_streaming.sh 5
# Terminal 3 : Silver puis fenêtres tumbling, sliding et session, Delta Gold
docker compose exec jupyter sh run_streaming.sh 6
```

Pour une démonstration rapide, ajouter `--speed 120` au producteur : l'heure des événements accélère et les fenêtres se ferment pendant la démo. Les résultats append arrivent après progression du watermark ; sans nouveaux événements, les dernières fenêtres restent ouvertes. `--seconds 120` sur les scripts streaming permet un arrêt programmé. Après arrêt, inspecter Gold :

```sh
docker compose exec jupyter sh run_streaming.sh 6 --inspect
docker compose run --rm --no-deps mc list
```

Le dashboard lit `artifacts/partie_5_progress.jsonl`, `partie_6_progress.jsonl`, `partie_6.json` et `partie_4.json`. Il ne fabrique aucune télémétrie et indique quand les mesures manquent. Les vues streaming/graphes ne sont pas filtrées par les filtres de l'historique. `FASTFOOD_LAKE` configure la racine du lac ; `FASTFOOD_KAFKA` le broker ; `FASTFOOD_TOPIC` le topic. Conserver exactement les mêmes checkpoints et paramètres de requête pour reprendre. Ne pas démarrer plusieurs instances de la même requête ni plusieurs écrivains Gold.

Chaque application streaming utilise deux cœurs afin que les parties 5 et 6 puissent fonctionner ensemble sur les quatre cœurs du cluster. Sans résultats locaux, l'interface utilise les instantanés réels fournis dans `docs/evidence/cluster` et `docs/evidence/batch`, explicitement présentés comme mesures enregistrées.

Les connecteurs Kafka et Delta sont résolus et inclus dans l'image Jupyter pendant sa construction. Les lancements parallèles ne dépendent donc pas d'un téléchargement Maven partagé au démarrage. Les téléchargements de l'image disposent de retries et de miroirs Maven.

### Contrôles complets et reprise

```sh
# Linux/Java 17/Python 3.11 : test Spark réel, sans dépendre de Kafka/MinIO
python -m pip install -r requirements-spark-test.txt
python tests/spark_integration.py
# Linux + Docker : six parties, arrêt de 2 minutes, reprise, preuves et captures
bash tools/validate_cluster.sh
```

Le test d'intégration vérifie les doublons, données tardives, enrichissement, reprise sans double compte, fenêtres et historique Delta. Le script de cluster attend un environnement de démonstration neuf et ne supprime aucun volume. Il génère les preuves dans `artifacts/`, y compris la comparaison des empreintes Silver après reprise. Le workflow **Full six-part cluster validation** offre la même exécution sur GitHub ; ses artifacts restent téléchargeables après échec pour diagnostiquer. Consulter [l'état de validation](docs/validation.md) pour les résultats réellement observés.

Spark suit les offsets dans ses checkpoints ; `kafka-consumer-groups.sh --describe` ne doit pas être considéré comme son registre de reprise. Le dédoublonnage utilise l'API Spark 3.5 `dropDuplicatesWithinWatermark` avec une clé commande/statut afin de borner l'état. Les garanties ne couvrent pas la perte de checkpoint, la rétention Kafka dépassée ou des doublons métier hors horizon. Voir [les explications théoriques](docs/theorie.md).

## Application et livrables finaux

Le projet comprend maintenant un tableau de bord responsive en français, utilisable avec Python 3.10+ sans installer de dépendance :

```sh
python dashboard.py
```

Sous Windows 10/11, copier **tout le dossier du projet** sur le nouveau PC (extraire le ZIP si necessaire), puis double-cliquer sur **`lancer_application.bat`**. Le lanceur detecte Python 3.10+ ou telecharge et installe automatiquement Python 3.13.11 depuis python.org pour le compte utilisateur, apres verification de sa signature. Internet est requis uniquement si Python doit etre installe. Le dashboard ne necessite aucun paquet pip supplementaire. Le navigateur s'ouvre automatiquement ; garder la fenetre ouverte et la fermer pour arreter le serveur. Si le port 8000 est occupe, un port libre est choisi.

Ce lanceur demarre le dashboard avec les donnees et preuves fournies. Le cluster distribue Spark/Kafka/MinIO et les traitements streaming se lancent separement selon les instructions ci-dessous.

Ouvrir **http://127.0.0.1:8000**. Les vues couvrent l'activité, les restaurants, la qualité et l'architecture. Les filtres ville/date s'appliquent aussi à l'export CSV (montants en centimes de MAD). L'historique fourni se trouve dans `livraison/orders_history.jsonl`. Pour utiliser un autre fichier, définir `FASTFOOD_DASHBOARD_HISTORY` puis redémarrer le serveur. Il s'agit d'un serveur de démonstration local, sans authentification ; les données sont chargées au démarrage.

Les calculs du dashboard utilisent Python standard sur le JSONL, indépendamment des scripts Spark. Le dernier jour de l'historique est partiel. Les dates utilisent UTC, avec bornes inclusives ; elles filtrent les événements, pas des cohortes de commandes.

| Livrable | Fichier |
| --- | --- |
| Rapport français | [PDF](docs/Rapport_FastFood_ma.pdf) · [source Markdown](docs/rapport.md) |
| Présentation, 15 diapositives | [PowerPoint](docs/Presentation_FastFood_ma.pptx) |
| Captures réelles desktop / mobile | [9 PNG](docs/screenshots) |
| Validation navigateur | [Résultats JSON](docs/browser-results.json) |
| Preuves du pipeline distribué | [Captures](docs/evidence/cluster/screenshots) · [logs et offsets](docs/evidence/cluster) |
| DAG et stages Spark rendus | [Captures Spark History](docs/evidence/dag/screenshots) · [métadonnées des jobs](docs/evidence/dag/spark_history_jobs.json) |

![Vue d'ensemble de l'application](docs/screenshots/01-vue-ensemble.png)

### Tests et reproduction

```sh
python -m unittest discover -s tests -v
python -m pip install -r requirements-dev.txt
# Garder python dashboard.py actif dans un autre terminal.
python tests/browser_check.py
python tools/update_validation.py
python tools/build_documents.py
```

Le contrôle navigateur utilise Google Chrome installé (`channel=chrome`). Sept tests unitaires valident les agrégats, arrondis, doublons, références absentes, filtres et métriques. Les tests navigateur vérifient les interactions, l'export, les résultats vides, les erreurs JavaScript et l'absence de débordement sur mobile. GitHub Actions exécute les tests unitaires, la compilation syntaxique et le test d’intégration Spark/Delta sur Linux.

**Validation effectuée :** contrôles locaux Python/Chrome, test Spark/Delta sur Linux et exécution des parties 1 à 4 sur le cluster Docker GitHub. Les totaux batch concordent : 50 000 événements, 48 962 uniques, 15 354 livraisons et 2 290 108,00 MAD de CA. Voir [validation.md](docs/validation.md) pour le résultat final du pipeline streaming distribué et ses preuves. Les fichiers anciens `livraison/Rapport_Jalon_1_FastFood.pdf`, l'archive ZIP et `preparer_remise.py` sont conservés comme préparation historique ; utiliser les livrables actuels de `docs/`.

## Environnement Big Data distribué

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
docker compose run --rm --no-deps mc upload
docker compose exec jupyter /opt/spark/bin/spark-submit partie_2_rdd.py
```

Les commandes livrées sont dédoublonnées par identifiant avant l'agrégation. Les sommes sont effectuées en centimes de MAD. Dans Spark History Server, ouvrir l'application de la Partie 2 et un job `P2 CA par ville` pour le DAG et les stages.

## Partie 3 · Spark SQL et DataFrames

```sh
docker compose exec jupyter /opt/spark/bin/spark-submit partie_3_dataframes.py
docker compose run --rm --no-deps mc list
```

Silver conserve les quatre statuts et une seule ligne par couple `order_id, status`. La jointure externe gauche préserve les événements dont le restaurant est absent du référentiel. Le répertoire Silver est réécrit en Parquet partitionné par ville. Le plan intégral est généré dans `artifacts/partie_3_explain.txt`. Pour le DAG, ouvrir un job de CA DataFrame de la Partie 3 dans Spark History Server.

## Partie 4 · Analyse de graphes avec GraphX et GraphFrames

```sh
docker compose exec jupyter /opt/spark/bin/spark-submit partie_4_graphframes.py
```

La dépendance `graphframes:graphframes:0.8.3-spark3.5-s_2.12` est installée dans l'image du Driver et le JAR est distribué aux Executors. Une arête regroupe les livraisons d'un client à un restaurant du référentiel. Le volume partagé `spark-checkpoints` donne accès aux checkpoints du graphe depuis les deux Workers. `connectedComponents` utilise le moteur GraphX pour éviter la croissance du plan SQL itératif observée avec la mémoire du Driver de ce cluster. Les scripts enregistrent leurs résultats structurés dans `artifacts/`.

Le répertoire [resultats](resultats) contient le [plan de jointure](resultats/explain_jointure.txt) et le [CA calculé par restaurant avec aggregateMessages](resultats/ca_restaurants_graphframes.csv), issus de l'exécution du jalon.

Les commandes `docker compose exec` ci-dessus s'utilisent également depuis un terminal Jupyter si la commande est exécutée directement dans le conteneur sans le préfixe `docker compose exec jupyter`. Pour arrêter l'environnement en conservant les volumes, utiliser `docker compose down`.
