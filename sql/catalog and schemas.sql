-- Databricks notebook source
CREATE CATALOG IF NOT EXISTS de_project
MANAGED LOCATION 'abfss://de-project@businessorder.dfs.core.windows.net/unity-catalog/de_project';

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS de_project.raw;
CREATE SCHEMA IF NOT EXISTS de_project.curated;
CREATE SCHEMA IF NOT EXISTS de_project.analytics;

-- COMMAND ----------

SHOW SCHEMAS IN de_project;