import os
from azure.storage.blob import BlobServiceClient



azure_connection_string = os.environ['AZURE_CONNECTION_STRING']
container = os.environ['CONTAINER_NAME']


blob_service_client = BlobServiceClient.from_connection_string(azure_connection_string)
container_client = blob_service_client.get_container_client(container)
