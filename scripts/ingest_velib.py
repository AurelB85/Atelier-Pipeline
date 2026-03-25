import os
import requests
import json
import boto3
from datetime import datetime

# Configuration
API_URL = "https://opendata.paris.fr/api/explore/v2.1/catalog/datasets/velib-disponibilite-en-temps-reel/exports/json"

# Connexion à MinIO (le nom d'hôte est 'minio' car on est dans Docker)
s3 = boto3.client('s3',
    endpoint_url='http://minio:9000',
    aws_access_key_id='admin',
    aws_secret_access_key='password'
)

def ingest():
    print(f"Extraction des données depuis : {API_URL}")
    try:
        response = requests.get(API_URL)
        response.raise_for_status()
        data = response.json()

        # Nom de fichier unique avec horodatage
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = f"velib_{timestamp}.json"

        # Création du bucket 'datalake' s'il n'existe pas
        bucket_name = 'datalake'
        try:
            s3.create_bucket(Bucket=bucket_name)
        except:
            pass

        # Envoi du JSON vers MinIO
        s3.put_object(
            Bucket=bucket_name,
            Key=f"raw/{filename}",
            Body=json.dumps(data)
        )
        print(f"Succès : {filename} sauvegardé dans le Data Lake.")

    except Exception as e:
        print(f"Erreur lors de l'ingestion : {e}")

if __name__ == "__main__":
    ingest()
