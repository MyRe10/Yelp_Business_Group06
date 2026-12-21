# Yelp Business Intelligence — Groupe 06

## 1. Résumé exécutif

Ce projet analyse le Yelp Open Dataset avec Apache Spark et PySpark afin d'étudier les facteurs descriptifs associés à la réputation et à l'activité des établissements.  
Le périmètre exploité comprend cinq fichiers JSON — Business, Review, User, Checkin et Tip — représentant **10 169 368 lignes avant nettoyage** et **10 169 301 après nettoyage**.  
La table Business contient **150 346 établissements**, avec une note moyenne d'environ **3,5967/5** ; près de **79,62 %** sont indiqués comme ouverts.  
Les résultats montrent une association très faible entre la note et le nombre d'avis (**r = 0,059244**) et entre la note et les check-ins (**r = 0,027810**), mais une association positive plus marquée entre avis et check-ins (**r = 0,675122**).  
La réputation et les indicateurs d'activité varient selon les catégories et les villes : par exemple, les Landmarks affichent une note moyenne de **4,17**, contre **3,29** pour les Airports dans les résultats analysés.  
Les tests de performance réalisés montrent notamment une lecture Parquet plus rapide que JSON (**0,37 s contre 1,66 s**) et une jointure Broadcast plus rapide que la jointure standard (**7,25 s contre 31,00 s**) dans l'environnement testé.  
Ces résultats décrivent des associations observées dans le jeu de données ; ils ne démontrent pas de causalité et restent dépendants de la couverture, des indicateurs et de l'environnement d'exécution.


## 2. Description des données

| Élément | Valeur |
|---|---|
| Source / URL | [Yelp Open Dataset](https://business.yelp.com/data/resources/open-dataset/) |
| Date de téléchargement | 18/12/2027 |
| Fichiers utilisés | `business`, `review`, `user`, `checkin`, `tip` |
| Format source | JSON |
| Taille totale sur disque | 21.3 GO |
| Nombre de lignes avant nettoyage | **10 169 368** |
| Nombre de lignes après nettoyage | **10 169 301** |
| Principales colonnes | Business : `business_id`, `name`, `city`, `state`, `stars`, `review_count`, `is_open`, `categories`, `attributes`; Review : `review_id`, `user_id`, `business_id`, `stars`, `date`, `text`; User : `user_id`, `name`, `review_count`, `yelping_since`; Checkin : `business_id`, `date`; Tip : `user_id`, `business_id`, `date`, `text`, `compliment_count` |

### Volumes par fichier

| Fichier | Description | Lignes avant nettoyage |
|---|---|---:|
| Business | Informations sur les établissements | 150 346 |
| Review | Avis des utilisateurs | 6 990 280 |
| User | Informations sur les utilisateurs | 1 987 897 |
| Checkin | Informations temporelles de check-ins | 131 930 |
| Tip | Conseils et remarques courtes | 908 915 |
| **Total** | | **10 169 368** |

Les cinq sources sont chargées à partir du format JSON. Les données sont traitées avec Spark pour permettre les opérations distribuées et les agrégations sur plusieurs millions d'enregistrements.

## 3. Task 1 — Qualité des données

| Contrôle | Résultat |
|---|---|
| Lignes avant nettoyage | **10 169 368** |
| Lignes après nettoyage | **10 169 301** |
| Doublons détectés | Tip --Nombre de groupes dupliqués : 59 et Nombre de lignes supplémentaires : 67 | aucun doublons dans les autres 
| Valeurs nulles principales | Contrôlées dans le notebook |
| Valeurs incohérentes détectées | 7 valeurs négatives de compteurs dans Review |
| Règles de nettoyage appliquées | Suppression de 67 lignes invalides de Tip ; remplacement de 7 compteurs négatifs de Review par 0 ; conservation des autres lignes |

### Explication des choix de nettoyage

Les **67 lignes invalides de Tip** ont été supprimées parce qu'elles ne satisfaisaient pas les contrôles de qualité appliqués à cette table. Les **7 valeurs négatives** de compteurs dans Review ont été remplacées par zéro : un compteur ne peut pas représenter une quantité négative, et cette correction permet de conserver les avis concernés sans leur attribuer une valeur impossible.

Aucune ligne supplémentaire n'a été supprimée lorsque les anomalies ne justifiaient pas une suppression. Le nettoyage a donc entraîné une perte de **67 enregistrements** ; les sept valeurs négatives ont été corrigées, et non supprimées. Les valeurs nulles doivent être interprétées selon le champ : une information descriptive manquante n'est pas nécessairement une erreur bloquante.

## 4. Task 2 — Filtrage et exploration

Les filtres et explorations permettent de comparer les établissements selon leur statut, leur localisation, leur catégorie et leur activité.

### Résultats de filtrage et d'exploration

| Filtre / dimension | Résultat observé | Interprétation |
|---|---|---|
| Établissements ouverts | **119 698 (79,62 %)** | La majorité des établissements sont indiqués comme ouverts. |
| Établissements fermés | **30 648 (20,38 %)** | Une part non négligeable des établissements est fermée. |
| Ville la plus représentée | Philadelphia : **14 569** établissements | Cette ville possède le plus grand effectif dans l'extrait analysé. |
| Catégorie la plus fréquente | Restaurants : **52 268** établissements | Les restaurants représentent la catégorie la plus fréquente ; les catégories peuvent se chevaucher. |
| Activité moyenne | **44,87 avis** par établissement | La moyenne est influencée par les établissements très commentés. |
| Note moyenne | **3,5967/5** | La note globale est proche de 3,6 sur 5. |

### Cas extrêmes

| Établissement / cas | Indicateur | Valeur observée | Pourquoi ce cas est intéressant |
|---|---|---:|---|
| Établissement le plus commenté (nom à reprendre du résultat de notebook) | `review_count` maximal | **7 568** | Valeur extrême qui peut influencer les moyennes et les classements. |
| Blues City Deli | Note brute / avis | **5,0 / 991** | Note maximale soutenue par un volume important d'avis. |
| Carlillos Cocina | Note brute / avis | **5,0 / 799** | Autre établissement très bien noté avec plusieurs centaines d'avis. |
| Free Tours By Foot | Note brute / avis | **5,0 / 769** | Cas utile pour comparer note élevée et volume d'avis. |
| Pat's King of Steaks | Note brute / avis | **3,0 / 4 250** | Volume élevé mais note moyenne plus faible ; son rang change avec le score pondéré. |

Les valeurs extrêmes ne sont pas automatiquement des erreurs. Un nombre élevé d'avis peut correspondre à une forte visibilité ou à une longue présence sur la plateforme. Il faut donc distinguer une valeur atypique mais plausible d'une valeur incohérente.

## 5. Task 3 — Agrégations

Les agrégations ont été réalisées par établissement, catégorie et ville. Les indicateurs principaux sont le nombre d'établissements, la note moyenne, le nombre moyen d'avis et l'indicateur de check-ins.

### Indicateurs globaux

| Indicateur | Résultat |
|---|---:|
| Nombre d'établissements | **150 346** |
| Note moyenne | **3,5967 / 5** |
| Nombre moyen d'avis par établissement | **44,8666** |
| Nombre maximal d'avis | **7 568** |
| Part des établissements ouverts | **79,615 %** |
| Part des établissements fermés | **20,385 %** |

Le dénominateur des taux d'ouverture et de fermeture est le nombre total d'établissements de Business (**150 346**). Les catégories Yelp peuvent être multiples pour un même établissement ; leurs effectifs ne doivent donc pas être additionnés comme s'il s'agissait de groupes exclusifs.

### Catégories les plus fréquentes

| Catégorie | Nombre d'établissements |
|---|---:|
| Restaurants | **52 268** |
| Food | **27 781** |
| Shopping | **24 395** |

### Comparaison de catégories selon les indicateurs d'activité et de réputation

| Catégorie | Moyenne de check-ins | Note moyenne |
|---|---:|---:|
| Airports | **2 147,42** | **3,29** |
| Casinos | **817,19** | Non reprise dans le tableau récapitulatif |
| Shopping Centers | **699,54** | Non reprise dans le tableau récapitulatif |
| Landmarks | **390,24** | **4,17** |
| Breweries | **344,37** | **4,09** |

Les Airports présentent une moyenne de check-ins élevée sans avoir la meilleure note moyenne. Les Landmarks et les Breweries présentent des notes moyennes élevées dans les résultats affichés. L'activité et la réputation ne mesurent donc pas la même dimension.

### Comparaison par ville

| Ville | Nombre d'établissements | Note moyenne | Moyenne d'avis | Moyenne de check-ins |
|---|---:|---:|---:|---:|
| Clearwater Beach | 163 | 3,63 | 134,26 | 191,33 |
| New Orleans | 6 209 | 3,82 | 102,33 | 239,41 |
| Santa Barbara | 3 829 | 4,05 | 70,42 | 132,57 |
| Philadelphia | 14 569 | 3,62 | 66,41 | 126,17 |
| Nashville | 6 971 | 3,64 | 64,78 | 117,24 |

Ces résultats montrent des différences entre les villes. Les effectifs étant différents, les moyennes doivent être interprétées avec prudence. Les seuils minimaux d'observations appliqués aux tableaux de catégories ou de villes doivent être indiqués à partir des filtres exacts du notebook ; ne pas supposer un seuil qui n'a pas été exécuté.

## 6. Task 4 — Jointures

Les jointures rapprochent les avis, les établissements, les utilisateurs et les informations de check-ins. Pour l'analyse de performance, les avis et les check-ins sont agrégés par `business_id` avant leur rapprochement avec Business, afin d'éviter de multiplier artificiellement les lignes d'un établissement.

| Jointure / contrôle | Type | Lignes en entrée | Lignes en sortie | Non-appariées |
|---|---|---:|---:|---:|
| Review avec Business | Vérification de correspondance par `business_id` | Review : 6 990 280 | À reprendre du résultat exact de jointure | **0 avis sans Business correspondant** |
| Review avec User | Vérification par `user_id` | Review : 6 990 280 | À reprendre du résultat exact de jointure | **33 avis sans User correspondant** |
| Business avec agrégat Review | Jointure sur `business_id` après agrégation | Business : 150 346 | À reprendre du notebook | À reprendre du notebook |
| Business avec agrégat Checkin | Jointure sur `business_id` après agrégation | Business : 150 346 | À reprendre du notebook | À reprendre du notebook |

Les clés principales sont `business_id` pour relier les établissements aux avis et aux check-ins, et `user_id` pour relier les avis aux utilisateurs. Business contient un enregistrement par établissement, tandis que Review peut contenir plusieurs avis pour un même établissement. Il s'agit donc d'une relation un-à-plusieurs entre Business et Review.

Les contrôles portent sur les identifiants non appariés et sur la cardinalité avant et après agrégation. Les nombres exacts de lignes en sortie des jointures doivent être repris des cellules du notebook plutôt que déduits.

## 7. Task 5 — Spark SQL

Trois requêtes analytiques ont été exécutées avec Spark SQL afin d'étudier les établissements Yelp selon leurs catégories, leurs villes et le volume de leurs avis. Les analyses utilisent la vue temporaire `business_sql`, créée à partir du DataFrame des établissements nettoyés.

### Requête 1 — Analyse des catégories les mieux notées

```sql
WITH categories_exploded AS (
    SELECT
        TRIM(category) AS category,
        business_id,
        stars,
        review_count
    FROM business_sql
    LATERAL VIEW EXPLODE(SPLIT(categories, ',')) t AS category
    WHERE categories IS NOT NULL
)
SELECT
    category,
    COUNT(DISTINCT business_id) AS nombre_etablissements,
    ROUND(AVG(stars), 2) AS note_moyenne,
    SUM(review_count) AS total_avis
FROM categories_exploded
GROUP BY category
HAVING COUNT(DISTINCT business_id) >= 100
ORDER BY note_moyenne DESC, nombre_etablissements DESC
LIMIT 15;
```

Cette requête sépare les différentes catégories de chaque établissement à l'aide de `EXPLODE` et `SPLIT`. Elle calcule ensuite le nombre d'établissements, la note moyenne et le nombre total d'avis pour chaque catégorie.

Le seuil minimum de 100 établissements permet de limiter l'analyse aux catégories suffisamment représentées. Les 15 catégories affichées sont classées selon leur note moyenne décroissante, puis selon le nombre d'établissements.

**Interprétation :** cette analyse permet d'identifier les catégories les mieux notées et de comparer leur réputation tout en tenant compte de leur représentativité.

**Résultats :** tableau obtenu avec `result1.show(15, truncate=False)`.

### Requête 2 — Analyse des avis par ville et catégorie

```sql
WITH business_categories AS (
    SELECT
        business_id,
        city,
        TRIM(category) AS category,
        stars,
        review_count
    FROM business_sql
    LATERAL VIEW EXPLODE(SPLIT(categories, ',')) t AS category
    WHERE categories IS NOT NULL
)
SELECT
    city,
    category,
    COUNT(DISTINCT business_id) AS nombre_etablissements,
    ROUND(AVG(stars), 2) AS note_moyenne,
    SUM(review_count) AS total_avis
FROM business_categories
GROUP BY city, category
HAVING COUNT(DISTINCT business_id) >= 100
ORDER BY total_avis DESC
LIMIT 15;
```

Cette requête analyse les établissements selon deux dimensions : la ville et la catégorie. Elle calcule, pour chaque combinaison, le nombre d'établissements, la note moyenne et le total des avis.

Le seuil minimum de 100 établissements est appliqué à chaque combinaison ville-catégorie. Les 15 combinaisons ayant le plus grand total d'avis sont ensuite affichées.

**Interprétation :** cette analyse permet d'identifier les combinaisons ville-catégorie qui concentrent le plus grand volume d'avis et de comparer leurs notes moyennes.

**Résultats :** tableau obtenu avec `result2.show(15, truncate=False)`.

### Requête 3 — Relation entre volume d'avis et réputation

```sql
WITH business_groups AS (
    SELECT
        business_id,
        stars,
        review_count,
        CASE
            WHEN review_count < 50 THEN 'Faible'
            WHEN review_count < 200 THEN 'Moyen'
            ELSE 'Eleve'
        END AS groupe_avis
    FROM business_sql
)
SELECT
    groupe_avis,
    COUNT(*) AS nombre_etablissements,
    ROUND(AVG(stars), 2) AS note_moyenne,
    ROUND(AVG(review_count), 2) AS moyenne_avis,
    SUM(review_count) AS total_avis
FROM business_groups
GROUP BY groupe_avis
ORDER BY
    CASE groupe_avis
        WHEN 'Faible' THEN 1
        WHEN 'Moyen' THEN 2
        ELSE 3
    END;
```

Cette requête répartit les établissements en trois groupes selon leur nombre d'avis :

- **Faible :** moins de 50 avis.
- **Moyen :** de 50 à 199 avis.
- **Élevé :** 200 avis ou plus.

Pour chaque groupe, elle calcule le nombre d'établissements, la note moyenne, la moyenne du nombre d'avis et le total des avis.

**Résultats obtenus :**

+-----------+---------------------+------------+------------+----------+
|groupe_avis|nombre_etablissements|note_moyenne|moyenne_avis|total_avis|
+-----------+---------------------+------------+------------+----------+
|Faible     |121091               |3.57        |15.34       |1857117   |
|Moyen      |23013                |3.68        |94.96       |2185300   |
|Eleve      |6242                 |3.89        |433.05      |2703091   |
+-----------+---------------------+------------+------------+----------+

**Interprétation :** le groupe Moyen présente une note moyenne de 3,68, supérieure à celle du groupe Faible (3,57). Cette différence montre une association descriptive entre le volume d'avis et la note moyenne, sans démontrer une relation de causalité.

### Comparaison Spark SQL et DataFrame

Les résultats contrôlés dans le notebook ont été comparés entre Spark SQL et l'API DataFrame. La comparaison a donné **zéro différence** pour les résultats vérifiés, ce qui confirme la cohérence des deux approches pour les analyses comparées.
## 8. Task 6 — Visualisations

Les visualisations servent à observer l'évolution temporelle et les différences entre catégories. Les graphiques générés dans le projet comprennent notamment l'évolution annuelle du nombre d'avis, la comparaison des catégories et les variations du volume d'avis pour certains établissements.

### Graphiques à insérer

Les images doivent être enregistrées dans `output/figures/` et les chemins ci-dessous doivent correspondre aux noms réels des fichiers exportés.

```markdown
![Évolution annuelle du nombre d'avis](output/figures/graphique1_evolution_annuelle.png)

![Comparaison des catégories](output/figures/graphique2_comparaison_categories.png)
```

**Interprétation :** l'évolution annuelle permet d'identifier les périodes de hausse et de baisse du volume d'avis. Les comparaisons par catégorie mettent en évidence des différences de réputation et d'activité. Les tendances observées ne suffisent pas à expliquer les causes des variations.

## 9. Task 7 — Window Functions

| Analyse | Fonction(s) utilisée(s) | Résultat principal |
|---|---|---|
| Classement par catégorie | `DENSE_RANK` | Classement des établissements dans cinq catégories (Restaurants, Food, Shopping, Beauty & Spas et Nightlife), en conservant les trois premiers rangs parmi ceux ayant au moins 100 avis. |
| Variation annuelle | `LAG` | Comparaison du nombre d'avis d'une année avec celui de l'année précédente, avec calcul de l'évolution absolue et en pourcentage. |
| Moyenne mobile | `AVG` avec fenêtre sur 3 années | Calcul de la moyenne du nombre d'avis sur l'année actuelle et les deux années précédentes afin de lisser les variations annuelles. |

Pour le classement par catégorie, une fenêtre est définie par `Window.partitionBy("category")`, puis `orderBy("stars", "review_count")` en ordre décroissant. Cette fenêtre permet de classer séparément les établissements de chaque catégorie. Seuls les établissements ayant au moins 100 avis sont retenus.

Pour l'analyse temporelle, les fenêtres sont définies avec `Window.orderBy("annee")` afin de traiter les données dans l'ordre chronologique. La fonction `LAG` permet de récupérer le nombre d'avis de l'année précédente et de calculer son évolution.

Enfin, la moyenne mobile utilise `rowsBetween(-2, 0)` avec la fonction `AVG`. Elle prend en compte l'année actuelle et les deux années précédentes. Pour les premières années, la moyenne est calculée sur les observations disponibles.

`DENSE_RANK` attribue un rang sans saut en cas d'égalité. `LAG` permet d'accéder à la valeur de la ligne précédente dans l'ordre défini. La moyenne mobile sur trois années réduit l'effet des fluctuations ponctuelles et facilite l'observation de la tendance générale.

## 10. Task 8 — Performance

### Environnement d'exécution

| Élément | Valeur |
|---|---|
| Système | Windows 10 Pro 22H2 |
| Processeur | 4 processeurs logiques signalés dans l'environnement de travail |
| RAM | 12 Go |
| Python | 3.13.0 |
| Java | 21.0.2 LTS |
| PySpark / Spark | 4.3.0 |
| Hadoop | 3.5.0 |

### Comparaisons réellement mesurées

| Configuration | Run 1 (s) | Run 2 (s) | Run 3 (s) | Moyenne (s) |
|---|---:|
| `local[1]` | 0.69 | 0.43 | 0.44  | 0.52 | 
| `local[*]` | 0.80 | 0.69 | 0.36  | 0.62 | 
| Lecture JSON | 1.76 | 1.54 | 1.69  | 1.66 | 
| Lecture Parquet | 0.38 | 0.33 | 0.40  | 0.37 | 
| Sans cache| 0.46 | 0.34 | 0.87  | 0.56 | 
| Avec cache | 0.69 | 0.62 | 0.52  | 0.61 | 
| Partitionnement A 2par | 1.16 | 0.58 | 0.54  | 0.76 | 
| Partitionnement B 8par | 0.75 | 0.90 | 0.78  | 0.81 | 
| Jointure standard | 31.35 | 28.85 | 32.81  | 31.00 | 
| Jointure Broadcast | 8.47 | 7.01 | 6.27  | 7.25 | 

Les mesures ci-dessus sont les temps observés disponibles. Les trois répétitions individuelles et leurs moyennes ne sont pas renseignées ici, car les valeurs Run 1, Run 2 et Run 3 ne sont pas disponibles dans les résultats conservés. Il ne faut pas les inventer. Les comparaisons de partitionnement ne sont pas détaillées faute de mesures vérifiées.

La jointure Broadcast est environ **4,28 fois plus rapide** que la jointure standard dans ce test. La table Business réduite utilisée pour cette comparaison est estimée à **0,86 MB**, sous le seuil de référence de **10 MB** mentionné dans le test.

**Conclusion de performance :** Parquet est plus rapide que JSON dans la mesure effectuée. Le cache n'a pas apporté de gain sur cette opération courte, car son coût de préparation peut dépasser le bénéfice de réutilisation. La jointure Broadcast a apporté un gain important lorsque la petite table pouvait être diffusée aux tâches. Les temps restent dépendants de la machine, de la charge, de la taille des données et des paramètres Spark.


## 11. Task 9 — Analyse spécialisée : Business Performance Analysis

Cette analyse étudie les relations descriptives entre la note moyenne, le nombre d'avis, l'indicateur de check-ins et les attributs des établissements. Les avis et les check-ins sont agrégés par établissement puis rapprochés de la table Business.

### 11.1 Corrélations entre indicateurs

| Variables comparées | Corrélation |
|---|---:|
| Note moyenne et nombre d'avis | **0,059244** |
| Note moyenne et nombre de check-ins | **0,027810** |
| Nombre d'avis et nombre de check-ins | **0,675122** |

La relation entre la note moyenne et le nombre d'avis est très faible. La relation entre la note et les check-ins est également très faible. En revanche, les avis et les check-ins présentent une association positive plus marquée.

Dans cette analyse, `nombre_checkins` représente le nombre d'entrées temporelles agrégées dans le champ Checkin et non le nombre exact de visiteurs.

### 11.2 Comparaison selon le statut

| Statut | Note moyenne | Moyenne d'avis | Moyenne de check-ins |
|---|---:|---:|---:|
| Ouvert | **3,62** | **48,38** | **92,26** |
| Fermé | **3,51** | **39,12** | **75,50** |

Les établissements ouverts présentent des moyennes légèrement plus élevées pour les trois indicateurs. Cette comparaison est descriptive et ne prouve pas que le statut ouvert entraîne une meilleure réputation ou une activité supérieure.

### 11.3 Variations annuelles importantes du nombre d'avis

**Hausses observées :**
- Armature Works, Tampa : **+618 avis en 2018**.
- Oceana Grill : **+562 avis en 2018**.
- Chubby Cattle, Philadelphia : **+547 avis en 2019**.

**Baisses observées :**
- Oceana Grill : **−1 025 avis en 2020**.
- Acme Oyster House : **−634 avis**.
- Ruby Slipper : **−634 avis**.

Ces variations signalent des changements dans les volumes annuels observés. Les données ne permettent pas, à elles seules, d'en déterminer la cause.

### 11.4 Score de réputation pondéré

Le score pondéré utilisé dans le projet est :

\[
Score = \frac{v}{v+m}R + \frac{m}{v+m}C
\]

où :
- \(R\) est la note moyenne de l'établissement ;
- \(v\) est le nombre d'avis de l'établissement ;
- \(C\) est la note moyenne globale, environ **3,597** ;
- \(m\) est le seuil choisi, fixé à **100 avis** dans cette analyse.

Le score rapproche davantage de la moyenne globale les établissements ayant peu d'avis. Lorsque le nombre d'avis augmente, la note propre de l'établissement reçoit davantage de poids.

Les dix premiers établissements du classement par note brute et du classement pondéré conservent le même ordre dans les résultats obtenus. Ils ont tous une note brute de 5,0 et plusieurs centaines d'avis. En revanche, le classement peut évoluer plus bas : **Pat's King of Steaks** passe du rang **101 133** selon la note brute au rang **148 501** selon le score pondéré. Le paramètre \(m=100\) est un choix analytique et peut modifier les scores et les rangs.

### 11.5 Réponses explicites aux cinq questions métier

#### Question métier 1 — Les établissements ayant le plus d'avis sont-ils les mieux notés ?

**Non, pas nécessairement.** La corrélation entre la note moyenne et le nombre d'avis est de **0,059244**, ce qui indique une association linéaire très faible. Le volume d'avis mesure le nombre de retours publiés, tandis que la note moyenne représente l'évaluation des utilisateurs. Un établissement populaire n'est donc pas automatiquement mieux noté.

#### Question métier 2 — Comment la réputation varie-t-elle selon la catégorie et la ville ?

La réputation varie selon la catégorie et la localisation. Parmi les catégories présentées, les **Landmarks** affichent une note moyenne de **4,17**, les **Breweries** de **4,09**, tandis que les **Airports** affichent **3,29**. Parmi les villes comparées, **Santa Barbara** présente une note moyenne de **4,05**, **New Orleans** de **3,82**, **Nashville** de **3,64** et **Philadelphia** de **3,62**. Ces comparaisons doivent tenir compte des effectifs et du volume d'avis de chaque groupe.

#### Question métier 3 — Les check-ins et les avis évoluent-ils de manière similaire ?

Les deux indicateurs présentent une association positive : la corrélation entre le nombre d'avis et l'indicateur de check-ins est de **0,675122**. Les établissements ayant davantage de check-ins tendent aussi à recevoir davantage d'avis. Toutefois, le nombre de check-ins utilisé ici correspond au nombre d'entrées temporelles agrégées et non au nombre exact de visiteurs. Cette corrélation ne prouve pas une causalité ni une évolution parfaitement identique.

#### Question métier 4 — Comment le seuil minimal d'avis modifie-t-il le classement ?

Le score pondéré réduit l'influence des notes calculées à partir de très peu d'évaluations en les rapprochant de la moyenne globale. Avec le paramètre **m = 100**, les dix premiers établissements conservent le même ordre dans les deux classements comparés, car ils ont tous une note de 5,0 et plusieurs centaines d'avis. Certaines positions changent toutefois fortement plus bas dans le classement : **Pat's King of Steaks** passe du rang **101 133** selon la note brute au rang **148 501** selon le score pondéré. Le résultat dépend du seuil choisi.

#### Question métier 5 — Quelles limites empêchent de conclure à une causalité entre attributs et réputation ?

L'étude est observationnelle et descriptive. Une corrélation ne prouve pas qu'une variable provoque une variation de l'autre. Plusieurs facteurs peuvent intervenir sans être entièrement observés : prix, qualité du service, concurrence, localisation, clientèle et ancienneté de l'établissement. Les utilisateurs qui publient des avis ne représentent pas nécessairement tous les clients. Les moyennes agrégées peuvent masquer des différences individuelles. Enfin, l'indicateur de check-ins n'est pas un comptage exact des visites et le score pondéré dépend du paramètre \(m\) retenu. Une étude causale nécessiterait des variables de contrôle supplémentaires et une méthode statistique adaptée.

## 12. Limites et menaces à la validité

- **Qualité et couverture :** le Yelp Open Dataset ne représente pas nécessairement tous les établissements ni tous les consommateurs.
- **Valeurs manquantes :** une valeur absente peut limiter certaines analyses sans être nécessairement une erreur ; les décomptes exacts par colonne doivent être consultés dans les sorties du notebook.
- **Biais possibles :** les utilisateurs qui publient des avis ou des check-ins peuvent avoir des comportements différents de ceux qui ne contribuent pas.
- **Périodes et seuils :** les résultats temporels dépendent de la période observée ; le seuil \(m=100\) du score pondéré est un choix de paramétrage.
- **Limites des indicateurs :** la note moyenne ne décrit pas toute la distribution des avis ; le nombre de check-ins agrégés ne représente pas un nombre exact de visiteurs.
- **Agrégation :** les moyennes par ville et catégorie peuvent masquer des différences entre établissements ; les catégories peuvent se chevaucher.
- **Environnement d'exécution :** les temps Spark dépendent du matériel, de la mémoire disponible, de la charge et des paramètres d'exécution.
- **Absence de causalité :** les corrélations et les comparaisons descriptives ne démontrent pas qu'un facteur cause une variation de réputation ou d'activité.

## 13. Contributions individuelles

Le tableau doit être adapté à la composition réelle du groupe. Le modèle de consigne fourni comporte cinq membres ; si le groupe compte quatre personnes, fusionner les tâches selon la répartition réellement effectuée et ne pas inventer de commits ou de Pull Requests.

| Membre                  | Tâches | Commits | Pull Requests | Contribution précise |
                
| Djeralfia Aicha Yasmine | 1-3 | À compléter | À compléter | À compléter |
| Fares rym               | 4-5 | À compléter | À compléter | À compléter |
| Bounoua Widad           | 6-7 | À compléter | À compléter | À compléter |
| Kremiai Hadjer          | 8-9 | À compléter | À compléter | À compléter |

**Lien du dépôt GitHub :** À compléter.

## 14. Conclusion générale

L'analyse du Yelp Open Dataset avec Spark a permis d'étudier la réputation et l'activité de **150 346 établissements**, à partir de plusieurs millions d'avis et d'informations complémentaires. Trois résultats ressortent : la note moyenne est très peu associée au nombre d'avis (**r = 0,059244**) ; les avis et l'indicateur de check-ins présentent une association positive plus importante (**r = 0,675122**) ; enfin, la réputation varie selon les catégories et les villes, ce qui montre l'intérêt d'une analyse multidimensionnelle.

Le score pondéré complète le classement par note brute en tenant compte du volume d'avis. Les expériences de performance montrent également l'intérêt du format Parquet et de la jointure Broadcast dans les conditions testées. Pour améliorer l'étude, il serait utile d'ajouter des variables explicatives, de contrôler les tailles d'échantillons, de tester plusieurs seuils pour le score pondéré et de répéter les mesures de performance dans des conditions standardisées.
