import json
import time
import requests
from kafka import KafkaProducer

# --- CONFIGURATION ---
# API Open Data Paris (Données Vélib en temps réel)
API_URL = "https://opendata.paris.fr/api/explore/v2.1/catalog/datasets/velib-disponibilite-en-temps-reel/records?limit=100"

# Configuration Kafka (doit correspondre à ton docker-compose)
KAFKA_BROKER = 'localhost:9092'
KAFKA_TOPIC = 'velib-stations'

# Intervalle de rafraîchissement : 1 heure (3600 secondes)
REFRESH_INTERVAL = 3600

# --- INITIALISATION ---
try:
    producer = KafkaProducer(
        bootstrap_servers=[KAFKA_BROKER],
        # On sérialise les données en JSON avant l'envoi
        value_serializer=lambda x: json.dumps(x).encode('utf-8'),
        # Paramètres de fiabilité
        retries=5
    )
    print(f"✅ Connexion réussie au broker Kafka sur {KAFKA_BROKER}")
except Exception as e:
    print(f"❌ Impossible de se connecter à Kafka : {e}")
    exit(1)

def fetch_and_send_data():
    """Récupère les données de l'API et les envoie dans le topic Kafka."""
    try:
        print(f"📡 Appel de l'API Vélib... ({time.strftime('%H:%M:%S')})")
        response = requests.get(API_URL, timeout=10)

        if response.status_code == 200:
            data = response.json()
            stations = data.get('results', [])

            if not stations:
                print("⚠️ Aucune donnée reçue de l'API.")
                return

            # Envoi de chaque station comme un message individuel
            for station in stations:
                producer.send(KAFKA_TOPIC, value=station)

            # On s'assure que tous les messages sont bien partis
            producer.flush()
            print(f"🚀 Succès : {len(stations)} stations envoyées au topic '{KAFKA_TOPIC}'.")
        else:
            print(f"❌ Erreur API (Status {response.status_code}) : {response.text}")

    except requests.exceptions.RequestException as e:
        print(f"⚠️ Erreur réseau lors de l'appel API : {e}")
    except Exception as e:
        print(f"💥 Une erreur inattendue est survenue : {e}")

# --- BOUCLE PRINCIPALE ---
if __name__ == "__main__":
    print(f"🌟 Démarrage du Producer (Fréquence : 1h)")
    print("Appuyez sur Ctrl+C pour arrêter le script proprement.")

    try:
        while True:
            fetch_and_send_data()

            print(f"😴 Mise en veille pour 1 heure... Prochain refresh à {time.strftime('%H:%M:%S', time.localtime(time.time() + REFRESH_INTERVAL))}")
            time.sleep(REFRESH_INTERVAL)

    except KeyboardInterrupt:
        print("\n🛑 Arrêt du script par l'utilisateur.")
    finally:
        producer.close()
        print("🔌 Connexion Kafka fermée. À bientôt !")
