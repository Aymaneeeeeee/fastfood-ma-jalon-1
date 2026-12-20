# Soutenance — parcours de 10 minutes

## Avant de commencer

Lancer le cluster avec `docker compose up -d --build` puis `python dashboard.py`. Les résultats des dernières validations sont fournis dans `docs/evidence/` ; le dashboard les utilise comme instantanés si aucun artifact local n'existe. Les horodatages permettent de distinguer ces résultats d'une nouvelle exécution.

Ouvrir le dashboard, Spark Master (8080), History (18080) et MinIO (9001). Préparer trois terminaux. Conserver les checkpoints si l'objectif est la reprise ; pour une démonstration réellement neuve, employer un nouveau bucket/racine via `FASTFOOD_LAKE` plutôt que supprimer les preuves existantes.

## 0:00–1:00 — Besoin et architecture

« Nous transformons les événements des commandes de quatre villes en données nettoyées et indicateurs. Kafka découple la production de Spark ; MinIO conserve Bronze, Silver et Gold. Le cluster possède un Master et deux Workers. » Montrer les Workers et distinguer Driver et Executors.

## 1:00–3:00 — Batch et qualité

Montrer les 50 000 événements, 15 354 livraisons et 2 290 108 MAD. Filtrer Rabat : 3 533 livraisons. Exporter le CSV, réinitialiser et montrer les 1 038 doublons. Expliquer qu'un statut distinct n'est pas un doublon. Dans Spark History, montrer le shuffle de reduceByKey et la jointure broadcast de SQL.

## 3:00–4:00 — Graphes

Montrer la vue Graphes : 7 138 sommets, 13 006 arêtes, 16 composantes pour le jeu fourni. Expliquer pourquoi R-153 entre dans le top PageRank alors que R-012 entre dans le top fréquence. Les relations distinctes et le volume de commandes ne mesurent pas la même chose.

## 4:00–7:00 — Démonstration streaming

```sh
# Terminal 1 : accélération du temps des événements pour une démonstration courte
docker compose exec jupyter python3 producer.py --mode kafka --bootstrap kafka:9092 --rate 20 --speed 120
# Terminal 2
docker compose exec jupyter sh run_streaming.sh 5
# Terminal 3
docker compose exec jupyter sh run_streaming.sh 6
```

Montrer plusieurs micro-batches, le compteur ville/statut, les fichiers Bronze/Silver et la vue Streaming. Le watermark doit avancer avec les événements. Les fenêtres Gold ne sont visibles qu'après finalisation : attendre assez de données ; ne pas confondre délai de watermark et panne. Expliquer tumbling, sliding et session avec leurs définitions du rapport.

## 7:00–9:00 — Reprise et Delta

Arrêter seulement les consommateurs en gardant le producteur actif deux minutes. Pour tenir la durée, commencer cet arrêt à 5:30 pendant l'explication des fenêtres. Relancer les mêmes commandes avec les mêmes checkpoints. Montrer les offsets, la comparaison de comptes/empreintes préalablement enregistrée et `--inspect` pour DESCRIBE HISTORY. Spark utilise son checkpoint, pas le registre des commits des consumer groups.

## 9:00–10:00 — Validation et limites

Montrer les tests locaux, Spark et cluster avec leurs liens dans validation.md. Distinguer exactly-once du sink, déduplication métier et politique de données tardives. Terminer sur les limites : jeu synthétique, serveur local sans authentification, durcissement nécessaire avant déploiement public.

## Si une source est indisponible pendant la soutenance

Présenter les captures et journaux de `docs/evidence/` comme une exécution enregistrée, avec son workflow et son horodatage. Ne pas présenter des instantanés comme du direct. Les scripts de reproduction et les échecs éventuels sont documentés.
