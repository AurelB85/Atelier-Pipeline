import json
import boto3
import psycopg2
from datetime import datetime

# 1. CONFIGURATION DES ACCÈS
# Note : L'hôte 'minio' et 'postgres' correspondent aux noms de tes conteneurs Docker
S3_CLIENT = boto3.client('s3',
    endpoint_url='http://minio:9000',
    aws_access_key_id='admin',
    aws_secret_access_key='password'
)

PG_CONN = "host=postgres dbname=airflow user=airflow password=airflow"

def transform_and_load():
    print("--- Début du traitement ETL : MinIO vers Postgres ---")

    # 2. RÉCUPÉRATION DU DERNIER FICHIER DANS LE DATALAKE (MinIO)
    try:
        response = S3_CLIENT.list_objects_v2(Bucket='datalake', Prefix='raw/')
        if 'Contents' not in response:
            print("Erreur : Le bucket 'datalake/raw/' est vide.")
            return

        # On trie pour avoir le fichier le plus récent en premier
        files = sorted(response['Contents'], key=lambda x: x['LastModified'], reverse=True)
        last_file = files[0]['Key']
        print(f"Fichier source détecté : {last_file}")

        obj = S3_CLIENT.get_object(Bucket='datalake', Key=last_file)
        data = json.loads(obj['Body'].read())

    except Exception as e:
        print(f"Erreur lors de la lecture sur MinIO : {e}")
        return

    # 3. EXTRACTION DE LA LISTE DES STATIONS (Gestion du format API v2.1)
    # L'API peut renvoyer soit une liste directe, soit un dictionnaire avec une clé 'results'
    stations = data.get('results', data) if isinstance(data, dict) else data
    print(f"Nombre de stations trouvées dans le JSON : {len(stations)}")

    # 4. CONNEXION À LA BASE DE DONNÉES ET INSERTION
    try:
        conn = psycopg2.connect(PG_CONN)
        cur = conn.cursor()

        for s in stations:
            # Extraction des coordonnées GPS (objet imbriqué)
            geo = s.get('coordonnees_geo', {})
            lat = geo.get('lat')
            lon = geo.get('lon')

            # Extraction des nouvelles infos pour le Dashboard
            commune = s.get('nom_arrondissement_communes')
            status = s.get('is_installed')      # Statut "OUI" ou "NON"
            docks = s.get('numdocksavailable')  # Nombre de places libres

            # Requête SQL de type UPSERT (Insert ou Update si existe déjà)
            cur.execute("""
                INSERT INTO velib_now (
                    station_id, name, capacity, bikes_available,
                    mechanical, ebike, lat, lon, last_reported,
                    commune, status, docks_available
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (station_id) DO UPDATE SET
                    bikes_available = EXCLUDED.bikes_available,
                    mechanical = EXCLUDED.mechanical,
                    ebike = EXCLUDED.ebike,
                    lat = EXCLUDED.lat,
                    lon = EXCLUDED.lon,
                    commune = EXCLUDED.commune,
                    status = EXCLUDED.status,
                    docks_available = EXCLUDED.docks_available,
                    last_reported = EXCLUDED.last_reported;
            """, (
                str(s.get('stationcode')),
                s.get('name', 'Inconnu'),
                s.get('capacity', 0),
                s.get('numbikesavailable', 0),
                s.get('mechanical', 0),
                s.get('ebike', 0),
                lat,
                lon,
                datetime.now(),
                commune,
                status,
                docks
            ))

        conn.commit()
        print(f"Succès : {len(stations)} stations mises à jour dans Postgres.")

    except Exception as e:
        print(f"Erreur lors de l'insertion Postgres : {e}")
    finally:
        if 'cur' in locals(): cur.close()
        if 'conn' in locals(): conn.close()

if __name__ == "__main__":
    transform_and_load()
