-- Dijalankan otomatis HANYA saat volume pgdata pertama kali dibuat.
-- Database "airflow" (metadata Airflow) dibuat lewat POSTGRES_DB.
CREATE DATABASE warehouse;
\connect warehouse
CREATE SCHEMA IF NOT EXISTS raw;
