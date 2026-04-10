# REPONSES.md

## Remarque sur l’environnement d’exécution

Docker ne fonctionnait pas correctement sur ma machine.  
J’ai donc réalisé ce TP dans un environnement **WSL / Ubuntu** avec **Apache Airflow installé localement**.

Comme je ne pouvais pas utiliser un vrai cluster HDFS via Docker Compose, j’ai mis en place une **simulation locale de HDFS** avec l’arborescence suivante :

- `local_hdfs/data/ecommerce/logs/raw`
- `local_hdfs/data/ecommerce/logs/processed`

Cette adaptation respecte la logique fonctionnelle complète du TP :
- génération de logs Apache
- stockage brut en zone `raw`
- attente via sensor
- analyse des logs
- branchement conditionnel selon le taux d’erreur
- archivage final vers `processed`

---

## Q1 — HDFS vs système de fichiers local

Il n’est pas recommandé de stocker des logs de 50 Go/jour uniquement sur le disque local d’un serveur Airflow ou sur un simple NFS.

### 1. Distribution du stockage
HDFS permet de répartir les données sur plusieurs machines, alors qu’un stockage local dépend d’un seul serveur.  
Cela permet d’augmenter la capacité de stockage plus facilement et d’absorber des volumes importants sur la durée.

### 2. Tolérance aux pannes
HDFS réplique les blocs de données sur plusieurs DataNodes.  
Ainsi, si une machine tombe en panne, les données restent accessibles à partir d’autres nœuds.  
Avec un disque local, une panne matérielle peut entraîner une perte de données immédiate.

### 3. Localité des données
Avec HDFS, les moteurs de traitement comme Spark peuvent exécuter les calculs au plus près des données stockées.  
Cela réduit les transferts réseau et améliore les performances sur les traitements volumineux.

### Conclusion
HDFS est plus adapté à un contexte Big Data car il apporte :
- capacité de stockage distribuée
- résilience
- meilleures performances pour les traitements massifs

---

## Q2 — NameNode comme SPOF

Le **NameNode** gère toutes les métadonnées de HDFS :
- arborescence
- localisation des blocs
- permissions
- structure logique des fichiers

### Que se passe-t-il si le NameNode tombe ?
- les DataNodes possèdent encore les blocs
- mais les clients ne peuvent plus localiser correctement les données
- les lectures et écritures sont bloquées

Donc le NameNode est bien un **point de défaillance unique** dans une architecture simple.

### Solution en production : NameNode HA
En production, Hadoop propose un mode **High Availability** avec :
- un **NameNode actif**
- un **NameNode standby**

En cas de panne du nœud actif, le standby peut prendre le relais.

### Rôle du JournalNode
Les **JournalNodes** servent à synchroniser les journaux d’édition entre les NameNodes.  
Ils permettent au NameNode de secours d’être à jour et de reprendre la main sans perte d’état récent.

---

## Q3 — HdfsSensor : poke vs reschedule

### Mode poke
Le sensor vérifie la condition à intervalles réguliers **tout en occupant un worker** pendant l’attente.

### Mode reschedule
Le sensor vérifie la condition, puis **libère le worker** entre deux vérifications.

### Différence principale
- `poke` consomme un slot de worker en continu
- `reschedule` économise les ressources

### Quand utiliser poke ?
Pour des attentes très courtes, quand on sait que le fichier ou la condition arrivera rapidement.

### Quand utiliser reschedule ?
Pour des attentes plus longues ou incertaines, par exemple lorsqu’un fichier externe peut arriver plusieurs minutes plus tard.

### Impact sur Airflow
Si plusieurs sensors utilisent `poke`, ils peuvent monopoliser tous les workers et empêcher les autres tâches de s’exécuter.

### Exemple concret
Si 20 DAGs attendent chacun un fichier en mode `poke`, et qu’il n’y a que quelques workers disponibles, la plateforme peut se retrouver bloquée.  
Avec `reschedule`, les workers sont libérés entre deux vérifications et restent disponibles pour d’autres tâches.

---

## Q4 — Réplication HDFS et cohérence des données

Dans le TP, la réplication est fixée à `1` pour simplifier l’environnement local.  
En production, on utilise souvent un facteur de réplication de `3`.

### Que se passe-t-il lors de l’écriture d’un bloc de 128 Mo avec réplication 3 ?
Trois copies du bloc sont écrites :
- une première sur un DataNode
- une deuxième sur un autre
- une troisième sur un troisième DataNode

L’écriture se fait en pipeline :
- le client envoie les données au premier DataNode
- le premier les transmet au second
- le second les transmet au troisième

### Avantages
- meilleure disponibilité
- meilleure tolérance aux pannes
- réduction du risque de perte de données

### Cohérence en lecture
HDFS garantit qu’un fichier n’est pas considéré comme totalement stable tant que son écriture n’est pas finalisée.  
Cela évite qu’un lecteur considère des données incomplètes comme un fichier final entièrement valide.

---

## Résultat obtenu dans ce TP

Le pipeline mis en place suit bien les étapes demandées :

1. génération des logs Apache
2. copie dans la zone `raw`
3. attente de la disponibilité du fichier avec un sensor
4. analyse des logs
5. calcul du taux d’erreur
6. branchement conditionnel selon le seuil
7. alerte si le taux d’erreur dépasse le seuil
8. archivage du fichier vers `processed`

### Résultats observés
- Nombre total de lignes : `1000`
- Nombre d’erreurs : `248`
- Taux d’erreur : `24.80 %`

Comme le seuil défini est de `5 %`, le DAG a choisi la branche :

- `alerter_equipe_ops`

Le fichier final a bien été déplacé vers :

- `local_hdfs/data/ecommerce/logs/processed/access_2026-04-09.log`

---

## Tests réalisés

Les tâches suivantes ont été testées avec succès :

- `generer_logs_journaliers`
- `uploader_vers_hdfs`
- `hdfs_file_sensor`
- `analyser_logs_hdfs`
- `brancher_selon_taux_erreur`
- `alerter_equipe_ops`
- `archiver_logs_hdfs`

Les tests ont confirmé :
- la génération correcte du fichier de logs
- sa copie dans `raw`
- sa détection par le sensor
- l’analyse des status codes et des URLs
- le calcul du taux d’erreur
- le choix de la branche d’alerte
- le déplacement final du fichier dans `processed`

---

## Captures d’écran incluses

1. Interface Airflow avec le DAG `logs_ecommerce_dag`
2. Test de `generer_logs_journaliers`
3. Test de `analyser_logs_hdfs`
4. Test de `brancher_selon_taux_erreur`
5. Résultat final avec le fichier déplacé dans `processed`

## Conclusion

Malgré l’indisponibilité de Docker sur ma machine, j’ai pu réaliser une version locale fidèle du TP sous WSL avec Airflow.  
La logique complète du pipeline a été respectée et validée étape par étape.