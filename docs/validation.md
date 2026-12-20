## État de validation observé

Les sept tests unitaires locaux et les contrôles Chrome des six vues desktop/mobile passent. Neuf captures réelles de l’application sont fournies, dont un détail Gold. Le générateur a été relancé pour 50 000 événements, graine 42, et reproduit les totaux de référence. Les preuves sont enregistrées dans docs/evidence/ et docs/browser-results.json.

Le workflow complet 50655680269 a réussi les six parties sur le véritable cluster Docker Linux : https://github.com/Aymaneeeeeee/fastfood-ma-jalon-1/actions/runs/50655680269. Deux Workers ALIVE et trois partitions Kafka sont confirmés ; les plans, logs, offsets, micro-batches et captures sont joints. Les consommateurs Bronze et production ont fonctionné simultanément avec un Executor de deux cœurs par application. La machine Windows n’a pas Docker/WSL : l’exécution distribuée a lieu sur le runner GitHub, tandis que le dashboard et les contrôles Python/Chrome sont exécutés localement.

Reprise Kafka : 2 213 lignes Silver avant arrêt, 5 955 après consommation du backlog, puis 5 955 après une nouvelle reprise sans messages. Toutes les clés métier sont uniques et les deux dernières empreintes sont identiques. Le contrôle supplémentaire confirme 238 fenêtres Gold non dupliquées, du revenu non nul et 12 versions Delta. La comparaison concerne les événements admis par la politique de watermark, pas une garantie d’accepter tout événement arbitrairement tardif.

Mesures batch du même run : médiane CA RDD 1.548 s ; DataFrame 1.693 s ; SQL 0.780 s. UDF 0.398 s contre expression when/otherwise 0.197 s après échauffement. Ces mesures sur 50 000 événements ne sont pas un benchmark généralisable ; l’ordre des passages, le cache et les démarrages influencent la comparaison. Le contrôle indépendant réconcilie RDD, SQL, Silver et revenus du graphe.

GraphFrames : 7 138 sommets, 13 006 arêtes, 41 livraisons hors référentiel exclues ; 16 composantes, plus grande de 3 164 sommets. PageRank : R-157, R-188, R-013, R-153, R-147. Fréquence : R-157, R-188, R-013, R-147, R-012. La structure des voisins fait entrer R-153 dans PageRank ; aggregateMessages et groupBy sont égaux sur tous les restaurants.

Le test d’intégration Spark/Delta réel est aussi conservé dans docs/evidence/spark : déduplication, schéma physique Silver, rejet tardif à watermark avancé, reprise, trois fenêtres et historique Delta. Ce test utilise une source fichier ; la preuve Kafka/MinIO est apportée séparément par le workflow complet. Les images de commandes sont des captures d’extraits de sorties réelles ; les journaux intégraux restent disponibles.

Transport : 6085 événements envoyés par le producteur correspondent exactement aux 6085 entrées des micro-batches Bronze validés. Bronze conserve aussi les doublons métier ; ce contrôle est distinct de la déduplication Silver.

Exemple tardif mesuré : événement 2026-11-09T12:20:00Z, maximum 2026-11-09T12:35:00Z (quinze minutes d'écart), watermark observé 2026-11-09T12:25:00.000Z ; compteur de lignes rejetées : 1. Le test contrôlé utilise une source fichier et les mêmes transformations de nettoyage que Kafka.

Captures Spark History vérifiées : Partie 2, job 4 : stages terminés = 3, ignorés = 0 ; Partie 3, job 51 : stages terminés = 1, ignorés = 1. Le DAG RDD montre les deux échanges shuffle et trois stages. Les données API et les captures des DAG rendus sont conservées dans docs/evidence/dag, workflow 50655260392.
