# On-Premise Source: VM + SQL Server 2019 (pendiente — dejar para el final por costo)

Este documento completa la pieza "On-Premise" del diagrama de arquitectura
original: una VM con SQL Server 2019 actuando como el sistema fuente, del
cual Data Factory extrae los datos vía un Self-Hosted Integration Runtime
(sin exponer el puerto SQL a internet).

**Decisión de diseño confirmada:** Self-Hosted Integration Runtime (no IP
pública + puerto 1433 abierto) — más seguro, más realista para simular un
origen on-premise real.

**Costo:** este es el recurso más caro del proyecto completo. Créalo al
final, úsalo el tiempo mínimo necesario para la demo/entrevista, y
desalócalo (`az vm deallocate`, no solo `stop` desde el SO) apenas termines
— una VM desalocada no cobra cómputo, solo el disco (centavos).

---

## Fase 1: Crear la VM

```bash
# Confirma que la imagen existe en tu región
az vm image list --publisher MicrosoftSQLServer --offer sql2019-ws2019 --all --output table | grep -i sqldev

export VM_NAME=globant-sql-vm
export VM_ADMIN_USER=globantadmin
export MY_IP=$(curl -s ifconfig.me)

az vm create \
  --resource-group $RESOURCE_GROUP \
  --name $VM_NAME \
  --image "MicrosoftSQLServer:sql2019-ws2019:sqldev:latest" \
  --size Standard_B2ms \
  --admin-username $VM_ADMIN_USER \
  --admin-password "$SQL_ADMIN_PASSWORD" \
  --public-ip-sku Standard \
  --storage-sku Standard_LRS \
  --output table

az vm show --resource-group $RESOURCE_GROUP --name $VM_NAME --show-details \
  --query "{name:name, powerState:powerState, publicIp:publicIps}" --output table

# Restringe RDP a solo tu IP (por defecto queda abierto a todo internet)
az network nsg rule list --resource-group $RESOURCE_GROUP --nsg-name ${VM_NAME}NSG --output table
az network nsg rule update --resource-group $RESOURCE_GROUP --nsg-name ${VM_NAME}NSG \
  --name default-allow-rdp --source-address-prefixes $MY_IP --output table
```

## Fase 2: Cargar los CSV en tablas SQL (sin RDP, vía `az vm run-command`)

```bash
# 1. Genera un SAS token de solo lectura para el contenedor 'landing'
export LANDING_SAS=$(az storage container generate-sas --name landing \
  --connection-string "$STORAGE_CONN_STR" --permissions r \
  --expiry $(date -u -v+2H '+%Y-%m-%dT%H:%MZ') --output tsv 2>/dev/null || \
  az storage container generate-sas --name landing \
  --connection-string "$STORAGE_CONN_STR" --permissions r \
  --expiry $(date -u -d '+2 hours' '+%Y-%m-%dT%H:%MZ') --output tsv)
# (el || cubre diferencia de sintaxis `date` entre macOS y Linux)

# 2. Script PowerShell que corre DENTRO de la VM: descarga CSVs, crea DB/tablas, BULK INSERT
cat > /tmp/setup_sql_vm.ps1 << PSEOF
New-Item -ItemType Directory -Force -Path C:\data | Out-Null
\$files = @("departments.csv","jobs.csv","hired_employees.csv")
foreach (\$f in \$files) {
    Invoke-WebRequest -Uri "https://${STORAGE_ACCOUNT}.blob.core.windows.net/landing/\$f?${LANDING_SAS}" -OutFile "C:\data\\\$f"
}

# Habilita SQL Auth mixto y define la contraseña de 'sa' (para que ADF/IR puedan conectarse luego)
sqlcmd -S localhost -Q "ALTER LOGIN sa WITH PASSWORD = '${SQL_ADMIN_PASSWORD}'; ALTER LOGIN sa ENABLE;"
Set-ItemProperty -Path 'HKLM:\SOFTWARE\Microsoft\Microsoft SQL Server\MSSQL15.MSSQLSERVER\MSSQLServer' -Name LoginMode -Value 2
Restart-Service MSSQLSERVER -Force
Start-Sleep -Seconds 15

sqlcmd -S localhost -U sa -P "${SQL_ADMIN_PASSWORD}" -Q "IF DB_ID('globant_source') IS NULL CREATE DATABASE globant_source;"
sqlcmd -S localhost -U sa -P "${SQL_ADMIN_PASSWORD}" -d globant_source -Q "IF OBJECT_ID('departments') IS NULL CREATE TABLE departments (id INT, department NVARCHAR(255)); IF OBJECT_ID('jobs') IS NULL CREATE TABLE jobs (id INT, job NVARCHAR(255)); IF OBJECT_ID('hired_employees') IS NULL CREATE TABLE hired_employees (id INT, name NVARCHAR(255), [datetime] NVARCHAR(50), department_id INT, job_id INT);"

sqlcmd -S localhost -U sa -P "${SQL_ADMIN_PASSWORD}" -d globant_source -Q "BULK INSERT departments FROM 'C:\data\departments.csv' WITH (FIELDTERMINATOR=',', ROWTERMINATOR='\n');"
sqlcmd -S localhost -U sa -P "${SQL_ADMIN_PASSWORD}" -d globant_source -Q "BULK INSERT jobs FROM 'C:\data\jobs.csv' WITH (FIELDTERMINATOR=',', ROWTERMINATOR='\n');"
sqlcmd -S localhost -U sa -P "${SQL_ADMIN_PASSWORD}" -d globant_source -Q "BULK INSERT hired_employees FROM 'C:\data\hired_employees.csv' WITH (FIELDTERMINATOR=',', ROWTERMINATOR='\n');"

sqlcmd -S localhost -U sa -P "${SQL_ADMIN_PASSWORD}" -d globant_source -Q "SELECT 'departments', COUNT(*) FROM departments UNION ALL SELECT 'jobs', COUNT(*) FROM jobs UNION ALL SELECT 'hired_employees', COUNT(*) FROM hired_employees;"
PSEOF

# 3. Ejecútalo dentro de la VM
az vm run-command invoke --resource-group $RESOURCE_GROUP --name $VM_NAME \
  --command-id RunPowerShellScript --scripts @/tmp/setup_sql_vm.ps1
```

**Nota honesta:** no se pudo probar este script contra una VM/SQL Server
real (sin acceso a Azure desde el sandbox). Los puntos más frágiles si algo
falla:
- El contexto de `run-command` (cuenta SYSTEM) necesita ser sysadmin en la
  instancia de SQL — las imágenes de Marketplace normalmente ya conceden
  esto al grupo de Administradores locales, pero si el `ALTER LOGIN`
  falla por permisos, la alternativa es conectarte una vez por RDP y
  correrlo manualmente desde SSMS.
- BULK INSERT asume que las filas con campos vacíos al final (ej.
  `job_id` faltante) se interpretan como `NULL` — así debería comportarse
  por defecto, pero conviene revisar los conteos del último SELECT contra
  lo esperado (12 / 183 / 1999 filas totales, sin filtrar inválidos —
  la validación real sigue ocurriendo después, en ADF).

## Fase 3: Instalar y registrar el Self-Hosted Integration Runtime

```bash
# 1. Crea el IR en ADF (obtiene las auth keys)
az datafactory integration-runtime self-hosted create \
  --resource-group $RESOURCE_GROUP --factory-name $ADF_NAME \
  --name ir-onprem-sql --output table

export IR_AUTH_KEY=$(az datafactory integration-runtime list-auth-key \
  --resource-group $RESOURCE_GROUP --factory-name $ADF_NAME \
  --name ir-onprem-sql --query authKey1 --output tsv)

# 2. Instala el agente y regístralo dentro de la VM
cat > /tmp/install_ir.ps1 << PSEOF
\$msi = "C:\data\IntegrationRuntime.msi"
Invoke-WebRequest -Uri "https://download.microsoft.com/download/E/4/7/E4771905-1079-445B-8BF9-8A1A075D8A10/IntegrationRuntime_5.44.8926.1.msi" -OutFile \$msi
Start-Process msiexec.exe -ArgumentList "/i \$msi /quiet /norestart" -Wait
Start-Sleep -Seconds 20
& "C:\Program Files\Microsoft Integration Runtime\5.0\Shared\dmgcmd.exe" -RegisterNewNode "${IR_AUTH_KEY}"
PSEOF

az vm run-command invoke --resource-group $RESOURCE_GROUP --name $VM_NAME \
  --command-id RunPowerShellScript --scripts @/tmp/install_ir.ps1

# 3. Verifica que quedó conectado
az datafactory integration-runtime show --resource-group $RESOURCE_GROUP \
  --factory-name $ADF_NAME --name ir-onprem-sql --output table
```
*(URL del instalador MSI: verifica la versión más reciente en
learn.microsoft.com antes de correr esto — los enlaces de descarga
directa de Microsoft cambian de versión con el tiempo.)*

## Fase 4: Conectar ADF a la VM

```bash
cat > /tmp/ls_onprem_sql.json << 'EOF'
{
  "type": "SqlServer",
  "connectVia": { "referenceName": "ir-onprem-sql", "type": "IntegrationRuntimeReference" },
  "typeProperties": {
    "connectionString": "Data Source=localhost;Initial Catalog=globant_source;User ID=sa",
    "password": {
      "type": "AzureKeyVaultSecret",
      "store": { "referenceName": "ls_key_vault", "type": "LinkedServiceReference" },
      "secretName": "sql-admin-password"
    }
  }
}
EOF

az datafactory linked-service create --resource-group $RESOURCE_GROUP --factory-name $ADF_NAME \
  --linked-service-name ls_onprem_sql --properties @/tmp/ls_onprem_sql.json --output table
```

Después de esto, se crean datasets `SqlServerTable` (no `AzureSqlTable`)
apuntando a `ls_onprem_sql`, y un nuevo pipeline (o una rama nueva del
existente) que copie desde ahí hacia `landing`/`bronze`/Azure SQL,
reemplazando la fuente actual (CSV en Blob) por esta fuente on-premise —
completando exactamente el flujo del diagrama original.

## Al terminar: apagar la VM (no solo "stop")

```bash
az vm deallocate --resource-group $RESOURCE_GROUP --name $VM_NAME --output table
```
`deallocate` libera el cómputo por completo (costo casi cero, solo disco).
Un simple apagado desde Windows dentro de la VM NO logra esto — Azure
sigue cobrando cómputo mientras el VM esté "Stopped" pero no "Deallocated".

Para volver a encenderla más adelante:
```bash
az vm start --resource-group $RESOURCE_GROUP --name $VM_NAME --output table
```
