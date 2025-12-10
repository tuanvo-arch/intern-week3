import random
from datetime import datetime

def get_place_from_api(**kwargs):
    places = [
        {"name": f"Place_{i}", 
        "rating": round(random.uniform(1.0, 5.0), 1)}
        for i in range(random.randint(1, 100))
    ]
    total_places = len(places)
    
    print(f"[{datetime.now()}] Fetched {total_places} places from API.")
    
    kwargs['ti'].xcom_push(key='places_list', value=places)
    kwargs['ti'].xcom_push(key='total_places', value=total_places)
    
    return places