# Guía paso a paso: tu primer despliegue en Azure (por bash)

Esta guía asume que nunca has usado Azure CLI. Vamos a ejecutar cada
comando por separado (no el script completo de una vez), para que veas
qué hace cada uno y puedas verificar que funcionó antes de seguir.

---

## Paso 0: Prerrequisitos

### 0.1 — Cuenta de Azure
Necesitas una cuenta de Azure con una suscripción activa. Si no tienes una,
Microsoft da $200 USD de crédito gratis por 30 días en https://azure.microsoft.com/free/

### 0.2 — Instalar Azure CLI
Elige tu sistema operativo:

```bash
# macOS
brew update && brew install azure-cli

# Ubuntu/Debian (Linux)
curl -sL https://aka.ms/InstallAzureCLIDeb | sudo bash

# Windows (PowerShell como administrador)
# winget install -e --id Microsoft.AzureCLI
```

Verifica que se instaló:
```bash
az --version
```
Deberías ver algo como `azure-cli 2.6x.x`.

### 0.3 — Iniciar sesión
```bash
az login
```
Esto abre tu navegador para que inicies sesión con tu cuenta de Microsoft.
Al terminar, la terminal muestra una lista en JSON de tus suscripciones.

### 0.4 — Confirmar la suscripción activa
```bash
az account show --output table
```
Si tienes más de una suscripción y no es la correcta:
```bash
az account list --output table          # ver todas
az account set --subscription "<nombre-o-id>"
```

---

## Paso 1: Variables y Resource Group

Todo lo que crees vive dentro de un "Resource Group" — una carpeta lógica.
Si algo sale mal, borras el grupo entero y desaparece todo junto (sin dejar
recursos huérfanos cobrándote).

```bash
cd globant-challenge   # entra a la carpeta del proyecto que ya tienes

export RESOURCE_GROUP="globant-challenge-rg"
export LOCATION="eastus"
export SQL_ADMIN_PASSWORD="TuPasswordSegura123!"   # 12+ caracteres, mayúscula, número, símbolo

az group create --name "$RESOURCE_GROUP" --location "$LOCATION" --output table
```

**Verificar:**
```bash
az group show --name "$RESOURCE_GROUP" --output table
```
Deberías ver el grupo con estado `Succeeded`.

---

## Paso 2: Container Registry (ACR) + construir la imagen

El ACR guarda tu imagen Docker. `az acr build` construye la imagen **en la
nube** (no necesitas Docker instalado localmente).

```bash
# El nombre debe ser único a nivel MUNDIAL (solo letras/números, sin guiones)
export ACR_NAME="globantchallenge$RANDOM"   # $RANDOM agrega un número para evitar choques
echo "Tu ACR se llama: $ACR_NAME"           # anótalo, lo usarás después

az acr create --resource-group "$RESOURCE_GROUP" --name "$ACR_NAME" \
  --sku Basic --admin-enabled true --output table
```

**Esto tarda ~1 minuto.** Verifica:
```bash
az acr show --name "$ACR_NAME" --output table
```

Ahora construye la imagen (tarda 3-5 minutos, verás el log de Docker en vivo):
```bash
az acr build --registry "$ACR_NAME" --image globant-challenge-api:latest \
  --file Dockerfile.azure .
```

**Si falla:** revisa que estés parado dentro de la carpeta `globant-challenge`
(donde está el `Dockerfile.azure`) y que el build termine con
`Run ID: ... was successful`.

---

## Paso 3: Almacenamiento (Blob + Data Lake Gen2)

```bash
export STORAGE_ACCOUNT="globantchallengesa$RANDOM"   # único, minúsculas, sin guiones
export DATALAKE_ACCOUNT="globantchallengedl$RANDOM"

# Cuenta normal: landing / backups / logs
az storage account create --name "$STORAGE_ACCOUNT" --resource-group "$RESOURCE_GROUP" \
  --location "$LOCATION" --sku Standard_LRS --kind StorageV2 --output table

STORAGE_CONN_STR=$(az storage account show-connection-string \
  --name "$STORAGE_ACCOUNT" --resource-group "$RESOURCE_GROUP" --output tsv)

for c in landing backups logs; do
  az storage container create --name "$c" --connection-string "$STORAGE_CONN_STR" --output table
done
```

**Verificar los 3 contenedores:**
```bash
az storage container list --connection-string "$STORAGE_CONN_STR" --output table
```

Ahora la cuenta con Data Lake Gen2 (`--hns true` habilita el namespace
jerárquico, necesario para Delta Lake/Databricks):
```bash
az storage account create --name "$DATALAKE_ACCOUNT" --resource-group "$RESOURCE_GROUP" \
  --location "$LOCATION" --sku Standard_LRS --kind StorageV2 --hns true --output table

DATALAKE_CONN_STR=$(az storage account show-connection-string \
  --name "$DATALAKE_ACCOUNT" --resource-group "$RESOURCE_GROUP" --output tsv)

for layer in bronze silver gold; do
  az storage container create --name "$layer" --connection-string "$DATALAKE_CONN_STR" --output table
done
```

---

## Paso 4: Azure SQL Database

```bash
export SQL_SERVER="globant-challenge-sql-$RANDOM"
export SQL_DB="globant"
export SQL_ADMIN_USER="globantadmin"

az sql server create --name "$SQL_SERVER" --resource-group "$RESOURCE_GROUP" \
  --location "$LOCATION" --admin-user "$SQL_ADMIN_USER" --admin-password "$SQL_ADMIN_PASSWORD" \
  --output table
```

Permite que servicios de Azure (como tu API) se conecten:
```bash
az sql server firewall-rule create --resource-group "$RESOURCE_GROUP" --server "$SQL_SERVER" \
  --name AllowAzureServices --start-ip-address 0.0.0.0 --end-ip-address 0.0.0.0 --output table
```

Crea la base en modo Serverless (se pausa sola si nadie la usa 1 hora —
importante para no gastar de más mientras pruebas):
```bash
az sql db create --resource-group "$RESOURCE_GROUP" --server "$SQL_SERVER" --name "$SQL_DB" \
  --edition GeneralPurpose --family Gen5 --capacity 1 --compute-model Serverless \
  --auto-pause-delay 60 --output table
```
**Esto tarda 2-3 minutos.**

**Verificar:**
```bash
az sql db show --resource-group "$RESOURCE_GROUP" --server "$SQL_SERVER" --name "$SQL_DB" --output table
```

---

## Paso 5: Key Vault (guarda tus secretos)

```bash
export KEY_VAULT="globant-kv-$RANDOM"

az keyvault create --name "$KEY_VAULT" --resource-group "$RESOURCE_GROUP" \
  --location "$LOCATION" --enable-rbac-authorization true --output table

az keyvault secret set --vault-name "$KEY_VAULT" --name "sql-admin-password" \
  --value "$SQL_ADMIN_PASSWORD" --output none
az keyvault secret set --vault-name "$KEY_VAULT" --name "storage-connection-string" \
  --value "$STORAGE_CONN_STR" --output none

echo "Secretos guardados correctamente."
```

---

## Paso 6: Monitoreo (Log Analytics + Application Insights)

```bash
export LOG_ANALYTICS="globant-logs-$RANDOM"

az monitor log-analytics workspace create --resource-group "$RESOURCE_GROUP" \
  --workspace-name "$LOG_ANALYTICS" --output table

LOG_ANALYTICS_ID=$(az monitor log-analytics workspace show \
  --resource-group "$RESOURCE_GROUP" --workspace-name "$LOG_ANALYTICS" --query customerId --output tsv)
LOG_ANALYTICS_KEY=$(az monitor log-analytics workspace get-shared-keys \
  --resource-group "$RESOURCE_GROUP" --workspace-name "$LOG_ANALYTICS" --query primarySharedKey --output tsv)

az monitor app-insights component create --app "globant-insights" \
  --resource-group "$RESOURCE_GROUP" --location "$LOCATION" \
  --workspace "$LOG_ANALYTICS_ID" --output table

APPINSIGHTS_CONN_STR=$(az monitor app-insights component show \
  --app "globant-insights" --resource-group "$RESOURCE_GROUP" \
  --query connectionString --output tsv)
```

---

## Paso 7: Container Apps (aquí vive tu API)

Primero el "entorno" (una especie de red/cluster lógico donde corren los
Container Apps):
```bash
export CONTAINERAPPS_ENV="globant-env"
export CONTAINER_APP="globant-challenge-api"

az extension add --name containerapp --upgrade   # primera vez, instala la extensión CLI

az containerapp env create --name "$CONTAINERAPPS_ENV" --resource-group "$RESOURCE_GROUP" \
  --location "$LOCATION" \
  --logs-workspace-id "$LOG_ANALYTICS_ID" --logs-workspace-key "$LOG_ANALYTICS_KEY" --output table
```
**Esto tarda 2-4 minutos.**

Ahora arma la cadena de conexión a Azure SQL y despliega el Container App:
```bash
AZURE_SQL_CONN="mssql+pyodbc://${SQL_ADMIN_USER}:${SQL_ADMIN_PASSWORD}@${SQL_SERVER}.database.windows.net:1433/${SQL_DB}?driver=ODBC+Driver+18+for+SQL+Server"

ACR_LOGIN_SERVER=$(az acr show --name "$ACR_NAME" --query loginServer --output tsv)
ACR_PASSWORD=$(az acr credential show --name "$ACR_NAME" --query "passwords[0].value" --output tsv)

az containerapp create \
  --name "$CONTAINER_APP" --resource-group "$RESOURCE_GROUP" \
  --environment "$CONTAINERAPPS_ENV" \
  --image "${ACR_LOGIN_SERVER}/globant-challenge-api:latest" \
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
  --output table
```
**Esto tarda 1-2 minutos.**

Dale permiso al API (vía su identidad administrada) para leer/escribir en Storage:
```bash
PRINCIPAL_ID=$(az containerapp show --name "$CONTAINER_APP" --resource-group "$RESOURCE_GROUP" \
  --query identity.principalId --output tsv)
STORAGE_ID=$(az storage account show --name "$STORAGE_ACCOUNT" --resource-group "$RESOURCE_GROUP" --query id --output tsv)

az role assignment create --assignee "$PRINCIPAL_ID" \
  --role "Storage Blob Data Contributor" --scope "$STORAGE_ID" --output table
```

---

## Paso 8: Verificar que todo funciona

```bash
APP_URL=$(az containerapp show --name "$CONTAINER_APP" --resource-group "$RESOURCE_GROUP" \
  --query properties.configuration.ingress.fqdn --output tsv)

echo "Tu API está en: https://${APP_URL}"
curl -s "https://${APP_URL}/health"
```
Deberías ver `{"status":"ok"}`.

Abre `https://<APP_URL>/docs` en el navegador — ahí ves el Swagger de tu API
corriendo en Azure.

Corre la migración histórica dentro del contenedor:
```bash
az containerapp exec --name "$CONTAINER_APP" --resource-group "$RESOURCE_GROUP" \
  --command "python -m scripts.migrate_historical_data"
```

---

## Cuando termines: cómo evitar que te sigan cobrando

Si esto era solo para practicar/probar, borra **todo el grupo** con un
solo comando (elimina cada recurso creado arriba, sin dejar nada suelto):
```bash
az group delete --name "$RESOURCE_GROUP" --yes --no-wait
```

---

## Solución de problemas comunes

| Error | Causa probable | Solución |
|---|---|---|
| `... is not available` (nombre) | Otro usuario en el mundo ya tomó ese nombre de Storage/ACR/SQL Server | Cambia el nombre, agrega más números al final |
| `InsufficientQuota` | Tu suscripción free tier no tiene cupo en esa región | Prueba con `--location westus2` o similar |
| `az: command not found` | Azure CLI no instalado o no está en el PATH | Revisa el Paso 0.2, reinicia la terminal |
| El Container App no arranca | La imagen no se construyó bien, o falta una variable de entorno | `az containerapp logs show --name $CONTAINER_APP --resource-group $RESOURCE_GROUP` |
| `pyodbc` falla al conectar a SQL | Firewall de SQL Server no permite la IP | Revisa el Paso 4, la regla `AllowAzureServices` |

---

## Alternativa: correr todo de un solo golpe

Una vez que entiendes cada paso, `infra/azure-deploy.sh` hace exactamente
esto mismo automatizado:
```bash
export SQL_ADMIN_PASSWORD="TuPasswordSegura123!"
./infra/azure-deploy.sh
```
