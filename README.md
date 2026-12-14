# TP Kafka avec Spring Boot

Une requête `POST /commandes` publie un objet `Commande` en JSON dans Kafka. L’identifiant sert de clé. Le consommateur mail et les deux consommateurs stock s’exécutent dans la même application pour la démonstration.

| Groupe | Consommateurs | Comportement |
| --- | --- | --- |
| `stock-group` | Stock 1 et Stock 2 | Les deux consommateurs se partagent les trois partitions. Un seul traite chaque commande dans ce groupe. |
| `mail-group` | Mail | Ce groupe lit les trois partitions indépendamment et simule un courriel dans les logs. |

L’API répond `202 Accepted` après confirmation de la publication par le broker. Le traitement stock et la simulation du courriel se poursuivent indépendamment. Une commande incomplète ou une quantité inférieure à 1 reçoit `400`. Une erreur de publication Kafka reçoit `503`.

