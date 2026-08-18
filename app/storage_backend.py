"""
Storage backend abstraction for AVRO backup/restore.

Selected via the STORAGE_BACKEND env var:
  - "local" (default): read/write files under BACKUP_DIR on local disk.
    What Challenge #1 expects for a local PoC.
  - "azure": read/write blobs in an Azure Blob Storage container. Used when
    deploying to Azure so backups survive container restarts/redeploys
    instead of living on a Container App's ephemeral disk (Data Storage
    tier of the Azure architecture).

app/backup.py is written against this interface only, so swapping backends
requires zero changes to backup/restore business logic.
"""
import os
from abc import ABC, abstractmethod


class StorageBackend(ABC):
    @abstractmethod
    def write(self, name: str, data: bytes) -> str:
        """Write bytes under `name`. Returns a human-readable location string."""

    @abstractmethod
    def read(self, name: str) -> bytes:
        """Read bytes previously written under `name`. Raises FileNotFoundError if absent."""

    @abstractmethod
    def exists(self, name: str) -> bool:
        ...


class LocalFilesystemBackend(StorageBackend):
    def __init__(self, base_dir: str):
        self.base_dir = base_dir
        os.makedirs(base_dir, exist_ok=True)

    def _path(self, name: str) -> str:
        return os.path.join(self.base_dir, name)

    def write(self, name: str, data: bytes) -> str:
        path = self._path(name)
        with open(path, "wb") as f:
            f.write(data)
        return path

    def read(self, name: str) -> bytes:
        path = self._path(name)
        if not os.path.exists(path):
            raise FileNotFoundError(f"No file found at {path}")
        with open(path, "rb") as f:
            return f.read()

    def exists(self, name: str) -> bool:
        return os.path.exists(self._path(name))


class AzureBlobBackend(StorageBackend):
    """
    Requires: pip install azure-storage-blob azure-identity

    Auth (checked in this order):
      1. AZURE_STORAGE_CONNECTION_STRING - simplest, good for dev/CI.
      2. AZURE_STORAGE_ACCOUNT_URL + DefaultAzureCredential - managed
         identity, recommended for production (no secrets in env vars;
         the Container App/App Service gets a system-assigned identity
         with "Storage Blob Data Contributor" on the storage account).

    The azure-sdk imports happen lazily inside __init__ so local dev/tests
    never need the azure packages installed at all.
    """
    def __init__(self, container_name: str):
        from azure.storage.blob import BlobServiceClient

        conn_str = os.environ.get("AZURE_STORAGE_CONNECTION_STRING")
        account_url = os.environ.get("AZURE_STORAGE_ACCOUNT_URL")

        if conn_str:
            self.client = BlobServiceClient.from_connection_string(conn_str)
        elif account_url:
            from azure.identity import DefaultAzureCredential
            self.client = BlobServiceClient(account_url=account_url, credential=DefaultAzureCredential())
        else:
            raise RuntimeError(
                "STORAGE_BACKEND=azure requires AZURE_STORAGE_CONNECTION_STRING "
                "or AZURE_STORAGE_ACCOUNT_URL to be set."
            )

        self.container_name = container_name
        self.container_client = self.client.get_container_client(container_name)
        try:
            self.container_client.create_container()
        except Exception:
            pass  # container already exists

    def write(self, name: str, data: bytes) -> str:
        blob_client = self.container_client.get_blob_client(name)
        blob_client.upload_blob(data, overwrite=True)
        return f"azure://{self.container_name}/{name}"

    def read(self, name: str) -> bytes:
        blob_client = self.container_client.get_blob_client(name)
        try:
            return blob_client.download_blob().readall()
        except Exception as e:
            raise FileNotFoundError(f"No blob found at {self.container_name}/{name}: {e}")

    def exists(self, name: str) -> bool:
        return self.container_client.get_blob_client(name).exists()


def get_storage_backend() -> StorageBackend:
    backend = os.getenv("STORAGE_BACKEND", "local").lower()
    if backend == "azure":
        container = os.getenv("AZURE_BACKUP_CONTAINER", "backups")
        return AzureBlobBackend(container)
    base_dir = os.getenv("BACKUP_DIR", "backups")
    return LocalFilesystemBackend(base_dir)
