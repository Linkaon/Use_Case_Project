# Use_Case_Project

/ui -> code pour le dashboard
/gateway -> API lien entre dashboard et tables
/services -> APIs des tables
    /auth-service -> API d'authentification (Postgre)
    /catalog-service -> API du schéma catalog (Mongo)
    /orders-service -> API du schéma orders (Mongo)
    /payment-service -> API du schéma payment (Mongo)
    /stock-service -> API du schéma inventory (Mongo)
/ci -> tests
/data -> code pour Kafka, Lakehouse, Spark
