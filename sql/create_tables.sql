-- Création de la table pour les données Vélib
CREATE TABLE IF NOT EXISTS velib_stations (
    station_id VARCHAR(50) PRIMARY KEY,
    name VARCHAR(255),
    capacity INT,
    num_bikes_available INT,
    num_docks_available INT,
    is_installed BOOLEAN,
    last_reported TIMESTAMP
);
