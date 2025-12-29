import time
import json
import os
import requests
from kafka import KafkaProducer


API_KEY = os.getenv("API_KEY")
API_KEY2 = os.getenv("API_KEY2")
BOOTSTRAP = "kafka:9092"
TOPIC = "weather-raw"

CITY_PARTITION_MAP = {
    "Casablanca": 0,
    "Paris": 1,
    "London": 2,
    "Rabat": 3,
    "New York": 4,
    "Tokyo": 5,
    "Berlin": 6,
    "Madrid": 7,
    "Rome": 8,
    "Moscow": 9
}

print("Waiting for Kafka to be ready...")
time.sleep(10) 

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

def get_coordinates(city_name):
    """ 
    Helper: Gets Lat/Lon from OpenWeather Geocoding API.
    """
    geo_url = f"http://api.openweathermap.org/geo/1.0/direct?q={city_name}&limit=1&appid={API_KEY}"
    try:
        response = requests.get(geo_url, timeout=10)
        response.raise_for_status()
        geo_data = response.json()
        
        if not geo_data:
            print(f"Could not find coordinates for {city_name}")
            return None, None
            
        return geo_data[0]['lat'], geo_data[0]['lon']
    except Exception as e:
        print(f"Error fetching coords for {city_name}: {e}")
        return None, None

def fetch_and_send_current_forecast():
    """ 
    Fetches the 5-Day/3-Hour Forecast, selects the FIRST item, and sends to Kafka.
    """
    for city, partition_id in CITY_PARTITION_MAP.items():
        
        # 1. Get Coordinates
        lat, lon = get_coordinates(city)
        if lat is None or lon is None: continue

        # 2. Fetch 5-Day/3-Hour Forecast
        weather_url = (
            f"https://api.openweathermap.org/data/2.5/forecast"
            f"?lat={lat}&lon={lon}&appid={API_KEY}&units=metric"
        )
        
        try:
            response = requests.get(weather_url, timeout=10)
            response.raise_for_status()
            weather_data = response.json()

            if "list" in weather_data and weather_data["list"]:
                item = weather_data["list"][0]
                
                payload = {
                    "region": city,
                    "timestamp": item["dt"],
                    "temp": item["main"]["temp"],
                    "feels_like": item["main"]["feels_like"],
                    "humidity": item["main"]["humidity"],
                    "pressure": item["main"]["pressure"],
                    "wind_speed": item["wind"]["speed"],
                    "wind_deg": item["wind"].get("deg", 0),
                    "visibility": item.get("visibility", 0)
                }

                # Send to specific partition
                producer.send(
                    TOPIC, 
                    value=payload, 
                    partition=partition_id 
                )
                
                print(f"Sent {city} (Part: {partition_id}) -> {payload['temp']}°C (Timestamp: {payload['timestamp']})")
            
        except Exception as e:
            print(f"Error fetching weather for {city}: {e}")

    producer.flush()

print("Starting Weather Stream (Fetch Interval: 10 min)...")

while True:
    fetch_and_send_current_forecast()
    
    print(" Sleeping for 10 min...")
    time.sleep(10 * 60)