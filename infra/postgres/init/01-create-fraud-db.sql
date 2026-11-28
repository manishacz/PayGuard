-- Runs once, on first initialisation of the Postgres data volume.
-- Database per service (ADR-0008): fraud-service gets its own database and user.
CREATE USER fraud WITH PASSWORD 'fraud';
CREATE DATABASE fraud OWNER fraud;
