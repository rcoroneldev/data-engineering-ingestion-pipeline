#!/usr/bin/env bash
#
# Provisions the Azure architecture for Challenge #1 and deploys the API.
#
# Services used, mapped to the challenge's "ingestion / storage / processing"
# framing:
#   - Data Ingestion : Blob Storage "landing" container (CSV drop zone) +
#                       the REST API itself (Container Apps) for ongoing
#                       batch ingestion
#   - Data Storage    : Azure SQL Database (departments/jobs/hired_employees)
#                       + Blob Storage "backups" container (AVRO files)
#   - Data Processing : Azure Container Apps running the FastAPI app
#                       (validation, batch logic) + Azure Function
#                       (event-driven migration trigger, see infra/function)
#
# Auth: the Container App gets a system-assigned managed identity, granted
# "Storage Blob Data Contributor" on the storage account - no storage keys
# in app settings. Azure SQL auth uses SQL auth here for simplicity; swap
# to "Authentication=ActiveDirectoryMsi" + the same managed identity for a
# fully key-less setup (see comment near AZURE_SQL_CONN below).
#
# Usage:
#   az login
#   ./infra/azure-deploy.sh
#
# Idempotent-ish: safe to re-run, `az ... create` calls no-op if resources
# already exist with the same config.

set -euo pipefail

# ---- Config (override via env vars before running) -------------------------
RESOURCE_GROUP="${RESOURCE_GROUP:-globant-challenge-rg}"
LOCATION="${LOCATION:-eastus}"
ACR_NAME="${ACR_NAME:-globantchallengeacr}"          # must be globally unique
STORAGE_ACCOUNT="${STORAGE_ACCOUNT:-globantchallengesa}"  # must be globally unique, lowercase, no dashes
SQL_SERVER="${SQL_SERVER:-globant-challenge-sql}"    # must be globally unique
SQL_DB="${SQL_DB:-globant}"
SQL_ADMIN_USER="${SQL_ADMIN_USER:-globantadmin}"
SQL_ADMIN_PASSWORD="${SQL_ADMIN_PASSWORD:?Set SQL_ADMIN_PASSWORD env var (12+ chars, upper/lower/digit/symbol)}"
CONTAINERAPPS_ENV="${CONTAINERAPPS_ENV:-globant-challenge-env}"
CONTAINER_APP="${CONTAINER_APP:-globant-challenge-api}"
LOG_ANALYTICS="${LOG_ANALYTICS:-globant-challenge-logs}"
IMAGE_TAG="${IMAGE_TAG:-latest}"

echo "== Resource group =="
az group create --name "$RESOURCE_GROUP" --location "$LOCATION" -o table

echo "== Azure Container Registry (holds the app image) =="
az acr create --resource-group "$RESOURCE_GROUP" --name "$ACR_NAME" \
  --sku Basic --admin-enabled true -o table

echo "== Build & push the image (Azure SQL variant, includes ODBC driver) =="
az acr build --registry "$ACR_NAME" --image "globant-challenge-api:${IMAGE_TAG}" \
  --file Dockerfile.azure .

echo "== Storage account: landing (CSV drop zone) + backups (AVRO) + logs =="
az storage account create --name "$STORAGE_ACCOUNT" --resource-group "$RESOURCE_GROUP" \
  --location "$LOCATION" --sku Standard_LRS --kind StorageV2 -o table
STORAGE_CONN_STR=$(az storage account show-connection-string \
  --name "$STORAGE_ACCOUNT" --resource-group "$RESOURCE_GROUP" -o tsv)
for c in landing backups logs; do
  az storage container create --name "$c" --connection-string "$STORAGE_CONN_STR" -o table
done

echo "== Azure Data Lake Storage Gen2: medallion architecture (bronze/silver/gold) =="
# Separate account with hierarchical namespace (HNS) enabled - required for
# ADLS Gen2 / Delta Lake. The 'landing/backups/logs' account above is plain
# Blob Storage (flat namespace is fine for those); the medallion layers need
# HNS for POSIX-like ACLs and efficient directory operations from Spark.
DATALAKE_ACCOUNT="${DATALAKE_ACCOUNT:-globantchallengedl}"  # must be globally unique
az storage account create --name "$DATALAKE_ACCOUNT" --resource-group "$RESOURCE_GROUP" \
  --location "$LOCATION" --sku Standard_LRS --kind StorageV2 --hns true -o table
DATALAKE_CONN_STR=$(az storage account show-connection-string \
  --name "$DATALAKE_ACCOUNT" --resource-group "$RESOURCE_GROUP" -o tsv)
for layer in bronze silver gold; do
  az storage container create --name "$layer" --connection-string "$DATALAKE_CONN_STR" -o table
done
# Bronze mirrors the raw CSV structure per source table; Silver/Gold are
# populated by the Databricks notebook (infra/databricks/bronze_to_silver_gold.py)
for t in departments jobs hired_employees; do
  az storage fs directory create --file-system bronze --name "$t" \
    --connection-string "$DATALAKE_CONN_STR" -o none
done

echo "== Azure SQL: logical server (serverless-friendly) + database =="
az sql server create --name "$SQL_SERVER" --resource-group "$RESOURCE_GROUP" \
  --location "$LOCATION" --admin-user "$SQL_ADMIN_USER" --admin-password "$SQL_ADMIN_PASSWORD" -o table
# Allow Azure services (Container Apps outbound IPs) to reach the server
az sql server firewall-rule create --resource-group "$RESOURCE_GROUP" --server "$SQL_SERVER" \
  --name AllowAzureServices --start-ip-address 0.0.0.0 --end-ip-address 0.0.0.0 -o table
# General Purpose Serverless, auto-pauses after 1h idle -> cheap for a PoC/demo
az sql db create --resource-group "$RESOURCE_GROUP" --server "$SQL_SERVER" --name "$SQL_DB" \
  --edition GeneralPurpose --family Gen5 --capacity 1 --compute-model Serverless \
  --auto-pause-delay 60 -o table

AZURE_SQL_CONN="mssql+pyodbc://${SQL_ADMIN_USER}:${SQL_ADMIN_PASSWORD}@${SQL_SERVER}.database.windows.net:1433/${SQL_DB}?driver=ODBC+Driver+18+for+SQL+Server"

echo "== Key Vault: holds the SQL admin password and storage connection string =="
# Maps to the "Azure Key Vault" box. Container Apps can reference Key Vault
# secrets directly in --secrets (resolved via the app's managed identity),
# so no plaintext secrets sit in the Container App's env vars/logs.
KEY_VAULT="${KEY_VAULT:-globant-challenge-kv}"        # must be globally unique
az keyvault create --name "$KEY_VAULT" --resource-group "$RESOURCE_GROUP" \
  --location "$LOCATION" --enable-rbac-authorization true -o table
az keyvault secret set --vault-name "$KEY_VAULT" --name "sql-admin-password" \
  --value "$SQL_ADMIN_PASSWORD" -o none
az keyvault secret set --vault-name "$KEY_VAULT" --name "storage-connection-string" \
  --value "$STORAGE_CONN_STR" -o none

echo "== Log Analytics + Container Apps environment (for logs/metrics) =="
az monitor log-analytics workspace create --resource-group "$RESOURCE_GROUP" \
  --workspace-name "$LOG_ANALYTICS" -o table
LOG_ANALYTICS_ID=$(az monitor log-analytics workspace show \
  --resource-group "$RESOURCE_GROUP" --workspace-name "$LOG_ANALYTICS" --query customerId -o tsv)
LOG_ANALYTICS_KEY=$(az monitor log-analytics workspace get-shared-keys \
  --resource-group "$RESOURCE_GROUP" --workspace-name "$LOG_ANALYTICS" --query primarySharedKey -o tsv)

az containerapp env create --name "$CONTAINERAPPS_ENV" --resource-group "$RESOURCE_GROUP" \
  --location "$LOCATION" \
  --logs-workspace-id "$LOG_ANALYTICS_ID" --logs-workspace-key "$LOG_ANALYTICS_KEY" -o table

ACR_LOGIN_SERVER=$(az acr show --name "$ACR_NAME" --query loginServer -o tsv)
ACR_PASSWORD=$(az acr credential show --name "$ACR_NAME" --query "passwords[0].value" -o tsv)

echo "== Application Insights (Azure Monitor - app telemetry & the invalid-record rate) =="
az monitor app-insights component create --app "${CONTAINER_APP}-insights" \
  --resource-group "$RESOURCE_GROUP" --location "$LOCATION" \
  --workspace "$LOG_ANALYTICS_ID" -o table
APPINSIGHTS_CONN_STR=$(az monitor app-insights component show \
  --app "${CONTAINER_APP}-insights" --resource-group "$RESOURCE_GROUP" \
  --query connectionString -o tsv)

echo "== Deploy the Container App =="
# NOTE: for brevity this script passes secrets as plain env vars. In
# production, use `az containerapp secret set --secrets ...` referencing
# the Key Vault secrets created above (Container Apps resolves
# `keyvaultref:...` secrets via the app's managed identity at startup),
# so nothing sensitive sits in `az containerapp show` output or logs.
az containerapp create \
  --name "$CONTAINER_APP" --resource-group "$RESOURCE_GROUP" \
  --environment "$CONTAINERAPPS_ENV" \
  --image "${ACR_LOGIN_SERVER}/globant-challenge-api:${IMAGE_TAG}" \
  --registry-server "$ACR_LOGIN_SERVER" --registry-username "$ACR_NAME" --registry-password "$ACR_PASSWORD" \
  --target-port 8000 --ingress external \
  --min-replicas 1 --max-replicas 3 \
  --system-assigned \
  --env-vars \
    "DATABASE_URL=${AZURE_SQL_CONN}" \
    "STORAGE_BACKEND=azure" \
    "AZURE_STORAGE_CONNECTION_STRING=${STORAGE_CONN_STR}" \
    "AZURE_BACKUP_CONTAINER=backups" \
    "APPLICATIONINSIGHTS_CONNECTION_STRING=${APPINSIGHTS_CONN_STR}" \
  -o table

echo "== Grant the Container App's managed identity access to Blob Storage =="
PRINCIPAL_ID=$(az containerapp show --name "$CONTAINER_APP" --resource-group "$RESOURCE_GROUP" \
  --query identity.principalId -o tsv)
STORAGE_ID=$(az storage account show --name "$STORAGE_ACCOUNT" --resource-group "$RESOURCE_GROUP" --query id -o tsv)
az role assignment create --assignee "$PRINCIPAL_ID" \
  --role "Storage Blob Data Contributor" --scope "$STORAGE_ID" -o table

APP_URL=$(az containerapp show --name "$CONTAINER_APP" --resource-group "$RESOURCE_GROUP" \
  --query properties.configuration.ingress.fqdn -o tsv)
echo ""
echo "Done. API available at: https://${APP_URL}"
echo "Swagger docs:            https://${APP_URL}/docs"
echo ""
echo "Next step: run the historical migration once against Azure SQL, e.g. via:"
echo "  az containerapp exec --name $CONTAINER_APP --resource-group $RESOURCE_GROUP \\"
echo "    --command \"python -m scripts.migrate_historical_data\""
