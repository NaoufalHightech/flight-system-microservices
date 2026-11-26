---
sessionId: session-261126-114200-oja6
---

# Requirements

### Objectif
Migrer les six services Maven vers Spring Boot 4.2.0 stable en conservant Java 21, et aligner Spring Cloud et la pile Kafka sur les versions compatibles gérées par Spring Boot.

### Portée
- Conserver les six POM autonomes ; ne pas créer de parent Maven commun.
- Cible proposée : Spring Cloud 2026.0.0, Spring for Apache Kafka 4.2.x et Kafka clients 4.2.x gérés par le BOM Boot 4.2.0. Aligner les images Kafka de `docker/docker-compose.yml` sur la ligne 4.2 après vérification de compatibilité.
- OpenRewrite et `spring-boot-properties-migrator` sont temporaires et seront retirés après migration, sauf décision ultérieure de les conserver.
- **Prérequis bloquant :** le statut Git est actuellement sale. Avant toute écriture, les changements existants doivent être committés ou sauvegardés par l’utilisateur et le dépôt doit être propre ; aucune modification locale ne sera rangée, écrasée ou réinitialisée automatiquement.

### Hors périmètre
Pas de refonte de l’architecture des services ni de changement des données métier ou de l’historique Git.

# Technical Design

### État et architecture actuels
- Le projet utilise Maven, avec six builds indépendants. Cinq POM déclarent Spring Boot 3.2.3 et le service notification 3.0.13 ; les cibles Maven déclarées sont Java 21. Les commandes de test précédentes ont tourné avec Java 25.
- Le service Booking dépend directement de `spring-kafka` et `spring-kafka-test`. `flight-booking-service/src/test/java/com/flight/booking/kafka/KafkaOutboxIntegrationTest.java` utilise `@EmbeddedKafka` ; `docker/docker-compose.yml` déclare trois brokers `apache/kafka:4.1.2`.
- Les versions candidates confirmées au moment de la planification sont Boot 4.2.0 et Spring Cloud 2026.0.0 ([train compatible Boot 4.2.0](https://spring.io/blog/2026/11/20/spring-cloud-2026-0-0-has-been-released)). La matrice Spring Kafka indique une ligne 4.2.x ; les clients Kafka resteront gérés par le BOM Boot plutôt que surchargés manuellement. Kafka 4.2.2 est la version stable consultée pour le broker ([téléchargements Kafka](https://kafka.apache.org/community/downloads)).

### Décisions et changements
- Appliquer séparément la recette OpenRewrite à chacun des POM autonomes. Versions relevées : `rewrite-maven-plugin` 6.69.0 et `rewrite-spring` 6.65.0 ; recette `org.openrewrite.java.spring.boot4.UpgradeSpringBoot_4_0`.
- La recette cible Boot 4.0 : après son exécution, mettre explicitement les services sur Boot 4.2.0 et Spring Cloud sur 2026.0.0, puis vérifier les dépendances résolues. Ajouter temporairement `spring-boot-properties-migrator` uniquement aux services dont les propriétés nécessitent ce diagnostic.
- Adapter les starters modulaires Boot 4, les usages Jackson vers Jackson 3 (`tools.jackson`) là où ils sont concernés, les mocks de tests vers `@MockitoBean` et les configurations/API Kafka si la compilation ou les tests révèlent des incompatibilités.
- Fichiers principaux : les six `pom.xml` sous `flight-auth-service`, `flight-booking-service`, `flight-gateway-service`, `flight-notification-service`, `flight-search-service` et `flight-user-service` ; `docker/docker-compose.yml` pour les trois brokers ; configurations `src/main/resources/application*.yml` et sources/tests touchés par les changements d’API.
- Retirer la configuration OpenRewrite et le migrateur temporaires une fois les versions et propriétés validées.

### Risques
Les starters modulaires, Jackson 3 et les dépendances Spring Cloud peuvent exiger des adaptations manuelles. Le starter Jaeger/OpenTracing déjà présent dans Booking est ancien et devra être vérifié pour compatibilité Boot 4. Le changement de version des brokers est conditionné par les tests du cluster local et par la préservation des volumes Kafka existants.

# Testing

### Validation
- Avant migration, enregistrer la version Java effective, les versions résolues par Maven, le statut Git et les résultats des tests par service ; interrompre l’exécution si le dépôt n’est pas propre.
- Après les adaptations, compiler et exécuter les tests Maven de chaque service avec Java 21, en distinguant clairement les échecs préexistants des régressions de migration.
- Vérifier les tests `KafkaOutboxIntegrationTest`, l’envoi/réception et la clé Kafka, puis les tests d’intégration Booking qui dépendent de Docker. Valider aussi le démarrage du cluster Compose après l’alignement des images.
- Inspecter les arbres de dépendances pour confirmer Boot 4.x, Spring Cloud 2026.0.0 et les versions Spring Kafka/Kafka clients du BOM ; vérifier que le plugin OpenRewrite et le migrateur temporaires ont disparu des POM finaux.

# Delivery Steps

### ! Step 1: Établir un baseline sûr
Un baseline de versions et de tests est enregistré avant toute modification, et la migration ne démarre que si le dépôt est propre.
- Vérifier le statut Git ; si des changements non committés ou fichiers nouveaux subsistent, s’arrêter et demander à l’utilisateur de les sauvegarder, sans les stasher ni les modifier.
- Relever la version du JDK réellement utilisée, les versions Maven résolues et l’état initial des tests pour chacun des six services.
- Confirmer les versions actuelles de Spring Boot, Spring Cloud, Spring Kafka et du broker Compose.

###   Step 2: Exécuter OpenRewrite temporairement
Les six services ont reçu les transformations mécaniques de la recette Spring Boot 4 avec leur état temporaire consigné dans un diff vérifiable.
- Ajouter temporairement `rewrite-maven-plugin` 6.69.0 et `rewrite-spring` 6.65.0 à chaque POM autonome, avec `org.openrewrite.java.spring.boot4.UpgradeSpringBoot_4_0`.
- Ajouter `spring-boot-properties-migrator` seulement aux modules où l’audit des propriétés le justifie.
- Exécuter la recette sur chaque service, examiner les modifications des POM, sources et tests, et conserver le résultat pour la phase d’alignement manuel.

###   Step 3: Finaliser l’alignement Boot, Cloud et Kafka
Les six services ciblent Boot 4.2.0 et leurs dépendances Spring Cloud/Kafka sont alignées sans versions Kafka forcées hors BOM.
- Mettre à jour chaque parent Boot vers 4.2.0 et la release train Spring Cloud vers 2026.0.0.
- Laisser le BOM Boot gérer Spring Kafka et Kafka clients ; mettre les trois images de `docker/docker-compose.yml` sur Kafka 4.2.2 après validation de la compatibilité du cluster.
- Corriger les changements Boot 4/Jackson 3, les starters modulaires, les annotations de mocks et les API/configurations Kafka dans les sources et tests affectés.
- Compiler et lancer les tests du service touché à chaque tranche de corrections, notamment les tests Kafka Booking et les tests nécessitant Docker.

###   Step 4: Retirer les éléments temporaires et valider l’ensemble
Les POM finaux ne contiennent plus de configuration temporaire, et la suite des six services est validée sur les versions cibles.
- Supprimer les déclarations temporaires OpenRewrite et `spring-boot-properties-migrator` des POM.
- Relancer les tests Maven des six services avec Java 21 et exécuter les tests d’intégration Kafka/Docker disponibles.
- Confirmer par les arbres Maven les versions effectives, vérifier la configuration du cluster Compose et rapporter précisément les tests bloqués par l’environnement.