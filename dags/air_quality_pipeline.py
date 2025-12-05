"""
Los Angeles Air Quality Data Pipeline for Apache Airflow 3.x

This DAG:
1. Fetches air quality data from the AirNow API for ALL Greater Los Angeles zip codes
2. Fetches data for 2 days (yesterday and 4 days ago) to minimize API calls
3. Calculates average AQI scores (1-4 scale based on EPA standards)  
4. Stores results in local PostgreSQL and syncs to Supabase

Compatible with: Airflow 3.0+
"""
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.models import Variable
from datetime import datetime, timedelta
import requests
import logging
import csv
import io
from typing import List, Dict, Optional
import time

# API Configuration
# AirNow API key should be set as Airflow Variable: 'airnow_api_key'
# Set it via: airflow variables set airnow_api_key "YOUR_API_KEY"
AIRNOW_BASE_URL = "https://www.airnowapi.org/aq/forecast/zipCode/"

# Supabase Configuration
# All Supabase credentials should be configured via Airflow connection 'supabase_db'
# Set it via Airflow UI: Admin > Connections > Add new connection
# Connection ID: supabase_db
# Connection Type: Postgres
# Host: db.xxxxxxxxxxxxx.supabase.co
# Schema: postgres
# Login: postgres
# Password: your_password
# Port: 5432
# Extra: {"sslmode": "require"}

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# All Greater Los Angeles area zip codes with coordinates
# Source: US Postal Service and geographic data
GREATER_LA_ZIP_CODES = {
    # Central LA
    '90001': {'lat': 33.9731, 'lon': -118.2479, 'city': 'Los Angeles'},
    '90002': {'lat': 33.9499, 'lon': -118.2468, 'city': 'Los Angeles'},
    '90003': {'lat': 33.9642, 'lon': -118.2728, 'city': 'Los Angeles'},
    '90004': {'lat': 34.0769, 'lon': -118.3089, 'city': 'Los Angeles'},
    '90005': {'lat': 34.0599, 'lon': -118.3089, 'city': 'Los Angeles'},
    '90006': {'lat': 34.0489, 'lon': -118.2926, 'city': 'Los Angeles'},
    '90007': {'lat': 34.0267, 'lon': -118.2849, 'city': 'Los Angeles'},
    '90008': {'lat': 34.0114, 'lon': -118.3409, 'city': 'Los Angeles'},
    '90010': {'lat': 34.0616, 'lon': -118.3089, 'city': 'Los Angeles'},
    '90011': {'lat': 34.0073, 'lon': -118.2581, 'city': 'Los Angeles'},
    '90012': {'lat': 34.0631, 'lon': -118.2379, 'city': 'Los Angeles'},
    '90013': {'lat': 34.0443, 'lon': -118.2467, 'city': 'Los Angeles'},
    '90014': {'lat': 34.0443, 'lon': -118.2521, 'city': 'Los Angeles'},
    '90015': {'lat': 34.0394, 'lon': -118.2665, 'city': 'Los Angeles'},
    '90016': {'lat': 34.0267, 'lon': -118.3520, 'city': 'Los Angeles'},
    '90017': {'lat': 34.0549, 'lon': -118.2593, 'city': 'Los Angeles'},
    '90018': {'lat': 34.0267, 'lon': -118.3089, 'city': 'Los Angeles'},
    '90019': {'lat': 34.0489, 'lon': -118.3409, 'city': 'Los Angeles'},
    '90020': {'lat': 34.0669, 'lon': -118.3089, 'city': 'Los Angeles'},
    '90021': {'lat': 34.0331, 'lon': -118.2436, 'city': 'Los Angeles'},
    '90022': {'lat': 34.0236, 'lon': -118.1563, 'city': 'Los Angeles'},
    '90023': {'lat': 34.0242, 'lon': -118.1973, 'city': 'Los Angeles'},
    '90024': {'lat': 34.0631, 'lon': -118.4369, 'city': 'Los Angeles'},
    '90025': {'lat': 34.0443, 'lon': -118.4483, 'city': 'Los Angeles'},
    '90026': {'lat': 34.0769, 'lon': -118.2652, 'city': 'Los Angeles'},
    '90027': {'lat': 34.1042, 'lon': -118.2926, 'city': 'Los Angeles'},
    '90028': {'lat': 34.0997, 'lon': -118.3261, 'city': 'Los Angeles'},
    '90029': {'lat': 34.0897, 'lon': -118.2941, 'city': 'Los Angeles'},
    '90031': {'lat': 34.0783, 'lon': -118.2136, 'city': 'Los Angeles'},
    '90032': {'lat': 34.0811, 'lon': -118.1758, 'city': 'Los Angeles'},
    '90033': {'lat': 34.0489, 'lon': -118.2083, 'city': 'Los Angeles'},
    '90034': {'lat': 34.0289, 'lon': -118.4008, 'city': 'Los Angeles'},
    '90035': {'lat': 34.0539, 'lon': -118.3797, 'city': 'Los Angeles'},
    '90036': {'lat': 34.0697, 'lon': -118.3508, 'city': 'Los Angeles'},
    '90037': {'lat': 34.0033, 'lon': -118.2872, 'city': 'Los Angeles'},
    '90038': {'lat': 34.0897, 'lon': -118.3211, 'city': 'Los Angeles'},
    '90039': {'lat': 34.1119, 'lon': -118.2593, 'city': 'Los Angeles'},
    '90040': {'lat': 33.9986, 'lon': -118.1519, 'city': 'Los Angeles'},
    '90041': {'lat': 34.1339, 'lon': -118.2083, 'city': 'Los Angeles'},
    '90042': {'lat': 34.1142, 'lon': -118.1922, 'city': 'Los Angeles'},
    '90043': {'lat': 33.9872, 'lon': -118.3322, 'city': 'Los Angeles'},
    '90044': {'lat': 33.9539, 'lon': -118.2906, 'city': 'Los Angeles'},
    '90045': {'lat': 33.9611, 'lon': -118.3947, 'city': 'Los Angeles'},
    '90046': {'lat': 34.0969, 'lon': -118.3611, 'city': 'Los Angeles'},
    '90047': {'lat': 33.9572, 'lon': -118.3072, 'city': 'Los Angeles'},
    '90048': {'lat': 34.0736, 'lon': -118.3736, 'city': 'Los Angeles'},
    '90049': {'lat': 34.0822, 'lon': -118.4731, 'city': 'Los Angeles'},
    '90056': {'lat': 33.9853, 'lon': -118.3719, 'city': 'Los Angeles'},
    '90057': {'lat': 34.0622, 'lon': -118.2769, 'city': 'Los Angeles'},
    '90058': {'lat': 33.9992, 'lon': -118.2369, 'city': 'Los Angeles'},
    '90059': {'lat': 33.9292, 'lon': -118.2468, 'city': 'Los Angeles'},
    '90061': {'lat': 33.9808, 'lon': -118.2689, 'city': 'Los Angeles'},
    '90062': {'lat': 34.0033, 'lon': -118.3072, 'city': 'Los Angeles'},
    '90063': {'lat': 34.0439, 'lon': -118.1858, 'city': 'Los Angeles'},
    '90064': {'lat': 34.0358, 'lon': -118.4258, 'city': 'Los Angeles'},
    '90065': {'lat': 34.1078, 'lon': -118.2269, 'city': 'Los Angeles'},
    '90066': {'lat': 34.0014, 'lon': -118.4297, 'city': 'Los Angeles'},
    '90067': {'lat': 34.0572, 'lon': -118.4108, 'city': 'Los Angeles'},
    '90068': {'lat': 34.1347, 'lon': -118.3261, 'city': 'Los Angeles'},
    '90069': {'lat': 34.0897, 'lon': -118.3808, 'city': 'Los Angeles'},
    
    # Westside & Beach Cities
    '90210': {'lat': 34.0900, 'lon': -118.4067, 'city': 'Beverly Hills'},
    '90211': {'lat': 34.0647, 'lon': -118.3828, 'city': 'Beverly Hills'},
    '90212': {'lat': 34.0619, 'lon': -118.4058, 'city': 'Beverly Hills'},
    '90230': {'lat': 33.9897, 'lon': -118.3972, 'city': 'Culver City'},
    '90232': {'lat': 34.0872, 'lon': -118.4236, 'city': 'Los Angeles'},
    '90245': {'lat': 33.9603, 'lon': -118.3958, 'city': 'El Segundo'},
    '90247': {'lat': 33.9022, 'lon': -118.3008, 'city': 'Gardena'},
    '90248': {'lat': 33.8839, 'lon': -118.3306, 'city': 'Hawthorne'},
    '90249': {'lat': 33.9158, 'lon': -118.3653, 'city': 'Inglewood'},
    '90250': {'lat': 33.9239, 'lon': -118.3419, 'city': 'Inglewood'},
    '90254': {'lat': 33.9039, 'lon': -118.3769, 'city': 'Lawndale'},
    '90255': {'lat': 33.9058, 'lon': -118.3522, 'city': 'Lawndale'},
    '90260': {'lat': 33.9389, 'lon': -118.3947, 'city': 'Lennox'},
    '90262': {'lat': 33.9572, 'lon': -118.4372, 'city': 'Los Angeles'},
    '90263': {'lat': 33.9572, 'lon': -118.4372, 'city': 'Los Angeles'},
    '90265': {'lat': 33.9572, 'lon': -118.4372, 'city': 'Los Angeles'},
    '90266': {'lat': 33.9572, 'lon': -118.4372, 'city': 'Los Angeles'},
    '90270': {'lat': 33.8247, 'lon': -118.3158, 'city': 'Rancho Palos Verdes'},
    '90272': {'lat': 33.8319, 'lon': -118.3169, 'city': 'Rancho Palos Verdes'},
    '90274': {'lat': 33.7839, 'lon': -118.3869, 'city': 'Rolling Hills'},
    '90275': {'lat': 33.7769, 'lon': -118.3947, 'city': 'Rolling Hills Estates'},
    '90277': {'lat': 33.8108, 'lon': -118.3936, 'city': 'Torrance'},
    '90278': {'lat': 33.7919, 'lon': -118.3536, 'city': 'Torrance'},
    '90280': {'lat': 33.8589, 'lon': -118.3989, 'city': 'Torrance'},
    '90290': {'lat': 33.8739, 'lon': -118.3519, 'city': 'Torrance'},
    '90291': {'lat': 33.9169, 'lon': -118.4169, 'city': 'Venice'},
    '90292': {'lat': 33.9572, 'lon': -118.4372, 'city': 'Marina Del Rey'},
    '90293': {'lat': 33.9572, 'lon': -118.4372, 'city': 'Playa Vista'},
    
    # San Fernando Valley
    '91301': {'lat': 34.2597, 'lon': -118.4228, 'city': 'Agoura Hills'},
    '91302': {'lat': 34.1539, 'lon': -118.4486, 'city': 'Calabasas'},
    '91303': {'lat': 34.1997, 'lon': -118.5989, 'city': 'Canoga Park'},
    '91304': {'lat': 34.2158, 'lon': -118.5997, 'city': 'Canoga Park'},
    '91306': {'lat': 34.2047, 'lon': -118.5736, 'city': 'Winnetka'},
    '91307': {'lat': 34.1919, 'lon': -118.6319, 'city': 'West Hills'},
    '91311': {'lat': 34.1789, 'lon': -118.5278, 'city': 'Chatsworth'},
    '91316': {'lat': 34.1658, 'lon': -118.5019, 'city': 'Encino'},
    '91321': {'lat': 34.1839, 'lon': -118.4336, 'city': 'Newbury Park'},
    '91324': {'lat': 34.2269, 'lon': -118.5369, 'city': 'Northridge'},
    '91325': {'lat': 34.2358, 'lon': -118.5158, 'city': 'Northridge'},
    '91326': {'lat': 34.2797, 'lon': -118.5469, 'city': 'Porter Ranch'},
    '91331': {'lat': 34.3069, 'lon': -118.4519, 'city': 'Santa Susana'},
    '91335': {'lat': 34.2108, 'lon': -118.4597, 'city': 'Reseda'},
    '91340': {'lat': 34.2608, 'lon': -118.5369, 'city': 'San Fernando'},
    '91342': {'lat': 34.2419, 'lon': -118.5289, 'city': 'Sylmar'},
    '91343': {'lat': 34.2639, 'lon': -118.5008, 'city': 'North Hills'},
    '91344': {'lat': 34.2319, 'lon': -118.4358, 'city': 'Granada Hills'},
    '91345': {'lat': 34.2947, 'lon': -118.4269, 'city': 'Mission Hills'},
    '91350': {'lat': 34.1808, 'lon': -118.4569, 'city': 'Sherman Oaks'},
    '91351': {'lat': 34.1658, 'lon': -118.5019, 'city': 'Sherman Oaks'},
    '91352': {'lat': 34.2589, 'lon': -118.5969, 'city': 'Thousand Oaks'},
    '91354': {'lat': 34.1719, 'lon': -118.6019, 'city': 'Westlake Village'},
    '91355': {'lat': 34.1458, 'lon': -118.6489, 'city': 'Woodland Hills'},
    '91356': {'lat': 34.1639, 'lon': -118.6069, 'city': 'Woodland Hills'},
    '91361': {'lat': 34.1222, 'lon': -118.7658, 'city': 'Westlake Village'},
    '91364': {'lat': 34.2789, 'lon': -118.5008, 'city': 'Canyon Country'},
    '91367': {'lat': 34.1797, 'lon': -118.6269, 'city': 'Woodland Hills'},
    '91381': {'lat': 34.2089, 'lon': -118.5989, 'city': 'Canoga Park'},
    '91384': {'lat': 34.2419, 'lon': -118.5289, 'city': 'Sylmar'},
    '91387': {'lat': 34.2319, 'lon': -118.4358, 'city': 'Granada Hills'},
    '91390': {'lat': 34.2947, 'lon': -118.4269, 'city': 'Mission Hills'},
    
    # Glendale/Pasadena Area
    '91201': {'lat': 34.1697, 'lon': -118.2897, 'city': 'Glendale'},
    '91202': {'lat': 34.1647, 'lon': -118.2619, 'city': 'Glendale'},
    '91203': {'lat': 34.1519, 'lon': -118.2558, 'city': 'Glendale'},
    '91204': {'lat': 34.1358, 'lon': -118.2608, 'city': 'Glendale'},
    '91205': {'lat': 34.1389, 'lon': -118.2408, 'city': 'Glendale'},
    '91206': {'lat': 34.1589, 'lon': -118.2319, 'city': 'Glendale'},
    '91207': {'lat': 34.1772, 'lon': -118.2408, 'city': 'Glendale'},
    '91208': {'lat': 34.1919, 'lon': -118.2319, 'city': 'Glendale'},
    '91210': {'lat': 34.1472, 'lon': -118.2489, 'city': 'Glendale'},
    '91214': {'lat': 34.2189, 'lon': -118.2408, 'city': 'La Crescenta'},
    
    # Pasadena/San Gabriel Valley
    '91101': {'lat': 34.1458, 'lon': -118.1444, 'city': 'Pasadena'},
    '91103': {'lat': 34.1639, 'lon': -118.1519, 'city': 'Pasadena'},
    '91104': {'lat': 34.1689, 'lon': -118.1269, 'city': 'Pasadena'},
    '91105': {'lat': 34.1358, 'lon': -118.1639, 'city': 'Pasadena'},
    '91106': {'lat': 34.1458, 'lon': -118.1269, 'city': 'Pasadena'},
    '91107': {'lat': 34.1508, 'lon': -118.0889, 'city': 'Pasadena'},
    '91108': {'lat': 34.1219, 'lon': -118.1069, 'city': 'San Marino'},
    
    # Long Beach Area
    '90802': {'lat': 33.7708, 'lon': -118.1822, 'city': 'Long Beach'},
    '90803': {'lat': 33.7589, 'lon': -118.1358, 'city': 'Long Beach'},
    '90804': {'lat': 33.7822, 'lon': -118.1519, 'city': 'Long Beach'},
    '90805': {'lat': 33.8592, 'lon': -118.1719, 'city': 'Long Beach'},
    '90806': {'lat': 33.7944, 'lon': -118.1908, 'city': 'Long Beach'},
    '90807': {'lat': 33.8308, 'lon': -118.1819, 'city': 'Long Beach'},
    '90808': {'lat': 33.8247, 'lon': -118.1136, 'city': 'Long Beach'},
    '90810': {'lat': 33.8172, 'lon': -118.2236, 'city': 'Carson'},
    '90813': {'lat': 33.7822, 'lon': -118.1869, 'city': 'Long Beach'},
    '90814': {'lat': 33.7689, 'lon': -118.1519, 'city': 'Long Beach'},
    '90815': {'lat': 33.7939, 'lon': -118.1158, 'city': 'Long Beach'},
    
    # South Bay Cities
    '90701': {'lat': 33.8469, 'lon': -118.2808, 'city': 'Artesia'},
    '90703': {'lat': 33.8689, 'lon': -118.0819, 'city': 'Cerritos'},
    '90704': {'lat': 33.9369, 'lon': -118.1308, 'city': 'Avalon'},
    '90706': {'lat': 33.9022, 'lon': -118.0839, 'city': 'Bellflower'},
    '90710': {'lat': 33.7972, 'lon': -118.3158, 'city': 'Harbor City'},
    '90712': {'lat': 33.8669, 'lon': -118.2989, 'city': 'Lakewood'},
    '90713': {'lat': 33.8908, 'lon': -118.3522, 'city': 'Lakewood'},
    '90715': {'lat': 33.8039, 'lon': -118.0739, 'city': 'Los Alamitos'},
    '90716': {'lat': 33.8908, 'lon': -118.1869, 'city': 'Seal Beach'},
    '90717': {'lat': 33.8739, 'lon': -118.0719, 'city': 'Signal Hill'},
    '90723': {'lat': 33.8039, 'lon': -118.3158, 'city': 'Lomita'},
    '90731': {'lat': 33.7447, 'lon': -118.3158, 'city': 'San Pedro'},
    '90732': {'lat': 33.7322, 'lon': -118.2906, 'city': 'San Pedro'},
    '90744': {'lat': 33.7908, 'lon': -118.3158, 'city': 'Wilmington'},
    '90745': {'lat': 33.8039, 'lon': -118.2658, 'city': 'Carson'},
    '90746': {'lat': 33.8819, 'lon': -118.0719, 'city': 'Carson'},
    '90747': {'lat': 33.8319, 'lon': -118.2736, 'city': 'Carson'},
    
    # Orange County (Northern)
    '90631': {'lat': 33.8889, 'lon': -118.0069, 'city': 'La Palma'},
    '91001': {'lat': 34.1889, 'lon': -118.1358, 'city': 'Altadena'},
    '91006': {'lat': 34.1458, 'lon': -118.0019, 'city': 'Arcadia'},
    '91007': {'lat': 34.1269, 'lon': -118.0519, 'city': 'Arcadia'},
    '91010': {'lat': 34.1419, 'lon': -117.9639, 'city': 'Bradbury'},
    '91011': {'lat': 34.1769, 'lon': -118.0019, 'city': 'Duarte'},
    '91016': {'lat': 34.1597, 'lon': -118.0019, 'city': 'La Canada Flintridge'},
    '91020': {'lat': 34.2039, 'lon': -118.2269, 'city': 'Montrose'},
    '91024': {'lat': 34.1647, 'lon': -118.0519, 'city': 'Sierra Madre'},
    '91030': {'lat': 34.1069, 'lon': -118.0019, 'city': 'South Pasadena'},
    '91040': {'lat': 34.2589, 'lon': -118.2269, 'city': 'Shadow Hills'},
    '91042': {'lat': 34.2589, 'lon': -118.3008, 'city': 'Tujunga'},
    
    # Other surrounding areas
    '91702': {'lat': 34.0958, 'lon': -117.8989, 'city': 'Azusa'},
    '91706': {'lat': 34.0789, 'lon': -117.9319, 'city': 'Baldwin Park'},
    '91711': {'lat': 34.1269, 'lon': -117.8658, 'city': 'Claremont'},
    '91722': {'lat': 34.0689, 'lon': -118.0269, 'city': 'Covina'},
    '91723': {'lat': 34.0858, 'lon': -117.8889, 'city': 'Covina'},
    '91724': {'lat': 34.1069, 'lon': -117.8658, 'city': 'Covina'},
    '91731': {'lat': 34.0739, 'lon': -117.9389, 'city': 'El Monte'},
    '91732': {'lat': 34.0689, 'lon': -118.0269, 'city': 'El Monte'},
    '91733': {'lat': 34.0539, 'lon': -118.0519, 'city': 'South El Monte'},
    '91740': {'lat': 34.0369, 'lon': -118.0519, 'city': 'Glendora'},
    '91741': {'lat': 34.1369, 'lon': -117.8658, 'city': 'La Verne'},
    '91744': {'lat': 34.0539, 'lon': -117.9489, 'city': 'La Puente'},
    '91745': {'lat': 34.0208, 'lon': -117.9589, 'city': 'Hacienda Heights'},
    '91746': {'lat': 34.0439, 'lon': -117.9989, 'city': 'Rowland Heights'},
    '91748': {'lat': 34.1069, 'lon': -117.8658, 'city': 'Rosemead'},
    '91750': {'lat': 34.0689, 'lon': -118.0269, 'city': 'San Dimas'},
    '91754': {'lat': 34.1069, 'lon': -117.8658, 'city': 'San Gabriel'},
    '91755': {'lat': 34.1019, 'lon': -118.0569, 'city': 'San Marino'},
    '91765': {'lat': 34.0208, 'lon': -117.9589, 'city': 'Diamond Bar'},
    '91766': {'lat': 34.0539, 'lon': -117.9989, 'city': 'Pomona'},
    '91767': {'lat': 34.0689, 'lon': -117.8219, 'city': 'Pomona'},
    '91768': {'lat': 34.0689, 'lon': -117.8219, 'city': 'Pomona'},
    '91770': {'lat': 34.0208, 'lon': -117.9589, 'city': 'Diamond Bar'},
    '91773': {'lat': 34.0322, 'lon': -117.8108, 'city': 'Rosemead'},
    '91775': {'lat': 34.0539, 'lon': -117.9989, 'city': 'San Gabriel'},
    '91776': {'lat': 34.0539, 'lon': -117.9989, 'city': 'San Gabriel'},
    '91780': {'lat': 34.1019, 'lon': -117.8658, 'city': 'Temple City'},
    '91789': {'lat': 34.0539, 'lon': -117.9989, 'city': 'West Covina'},
    '91790': {'lat': 34.0689, 'lon': -117.9389, 'city': 'West Covina'},
    '91791': {'lat': 34.0689, 'lon': -117.9389, 'city': 'West Covina'},
    '91792': {'lat': 34.0689, 'lon': -117.9389, 'city': 'West Covina'},
    '91801': {'lat': 34.0958, 'lon': -118.1269, 'city': 'Alhambra'},
    '91803': {'lat': 34.0739, 'lon': -118.1269, 'city': 'Alhambra'},
}


def create_tables():
    """Create all necessary tables in PostgreSQL if they don't exist"""
    hook = PostgresHook(postgres_conn_id='airflow_db')
    conn = hook.get_conn()
    cursor = conn.cursor()
    
    # Table 1: Zip code to coordinate mapping
    create_zip_mapping_sql = """
    CREATE TABLE IF NOT EXISTS zip_code_mapping (
        zip_code TEXT PRIMARY KEY,
        latitude REAL NOT NULL,
        longitude REAL NOT NULL,
        city TEXT,
        state TEXT DEFAULT 'CA',
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    
    # Table 2: Daily air quality data (raw data from API)
    create_daily_aq_sql = """
    CREATE TABLE IF NOT EXISTS daily_air_quality (
        id SERIAL PRIMARY KEY,
        zip_code TEXT NOT NULL,
        date_forecast DATE NOT NULL,
        date_issue DATE,
        reporting_area TEXT,
        state_code TEXT,
        latitude REAL,
        longitude REAL,
        parameter_name TEXT,
        aqi INTEGER,
        category_number INTEGER,
        category_name TEXT,
        action_day BOOLEAN,
        discussion TEXT,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        UNIQUE(zip_code, date_forecast, parameter_name)
    );
    
    CREATE INDEX IF NOT EXISTS idx_daily_aq_zip_date 
    ON daily_air_quality(zip_code, date_forecast);
    
    CREATE INDEX IF NOT EXISTS idx_daily_aq_date 
    ON daily_air_quality(date_forecast);
    """
    
    # Table 3: Final zip codes table (for Supabase)
    create_zip_codes_sql = """
    CREATE TABLE IF NOT EXISTS zip_codes (
        zip_code TEXT PRIMARY KEY,
        latitude REAL,
        longitude REAL,
        city TEXT,
        state TEXT DEFAULT 'CA',
        aqi_3day_avg REAL,
        aqi_score INTEGER,
        score_label TEXT,
        last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        data_points_count INTEGER
    );
    """
    
    cursor.execute(create_zip_mapping_sql)
    cursor.execute(create_daily_aq_sql)
    cursor.execute(create_zip_codes_sql)
    
    # Migrate old column name if it exists
    migrate_column_sql = """
    DO $$ 
    BEGIN
        IF EXISTS (
            SELECT 1 FROM information_schema.columns 
            WHERE table_name = 'zip_codes' AND column_name = 'aqi_10day_avg'
        ) THEN
            ALTER TABLE zip_codes RENAME COLUMN aqi_10day_avg TO aqi_3day_avg;
        END IF;
    END $$;
    """
    cursor.execute(migrate_column_sql)
    
    conn.commit()
    cursor.close()
    conn.close()
    
    logging.info("Successfully created/verified all tables and migrated column names")


def initialize_zip_code_mapping():
    """Populate the zip_code_mapping table with all Greater LA zip codes"""
    hook = PostgresHook(postgres_conn_id='airflow_db')
    conn = hook.get_conn()
    cursor = conn.cursor()
    
    insert_sql = """
    INSERT INTO zip_code_mapping (zip_code, latitude, longitude, city, state)
    VALUES (%s, %s, %s, %s, %s)
    ON CONFLICT (zip_code) DO UPDATE SET
        latitude = EXCLUDED.latitude,
        longitude = EXCLUDED.longitude,
        city = EXCLUDED.city,
        state = EXCLUDED.state
    """
    
    for zip_code, coords in GREATER_LA_ZIP_CODES.items():
        cursor.execute(insert_sql, (
            zip_code,
            coords['lat'],
            coords['lon'],
            coords['city'],
            'CA'
        ))
    
    conn.commit()
    cursor.close()
    conn.close()
    
    logging.info(f"Initialized {len(GREATER_LA_ZIP_CODES)} zip codes in mapping table")


def fetch_airnow_data(zip_code: str, date: str, distance: int = 1) -> Optional[List[Dict]]:
    """
    Fetch air quality data from AirNow API for a specific zip code and date.
    
    Args:
        zip_code: 5-digit zip code
        date: Date in YYYY-MM-DD format
        distance: Search radius in miles (default 1 for precise location)
    
    Returns:
        List of dictionaries containing air quality data, or None if error
    """
    # Get API key from Airflow Variables
    try:
        api_key = Variable.get('airnow_api_key')
    except Exception as e:
        logging.error(f"Failed to get AirNow API key from Airflow Variables: {str(e)}")
        logging.error("Please set the API key: airflow variables set airnow_api_key 'YOUR_KEY'")
        return None
    
    url = AIRNOW_BASE_URL
    params = {
        'format': 'text/csv',
        'zipCode': zip_code,
        'date': date,
        'distance': distance,
        'API_KEY': api_key
    }
    
    try:
        logging.info(f"Fetching AirNow data for {zip_code} on {date}")
        response = requests.get(url, params=params, timeout=30)
        response.raise_for_status()
        
        # Parse CSV response
        csv_data = csv.DictReader(io.StringIO(response.text))
        results = list(csv_data)
        
        logging.info(f"Fetched {len(results)} records for zip_code={zip_code}, date={date}")
        return results
        
    except requests.exceptions.RequestException as e:
        logging.error(f"API request failed for zip_code={zip_code}, date={date}: {str(e)}")
        return None
    except Exception as e:
        logging.error(f"Error parsing API response: {str(e)}")
        return None

def fetch_and_store_air_quality(**context):
    """
    Fetch air quality data for 2 specific days: yesterday and 4 days ago.
    This gives us 2 data points for averaging while minimizing API calls.
    Excludes run date to avoid incomplete data.
    """
    # Airflow 3: Use logical_date instead of execution_date
    logical_date = context.get('logical_date') or context.get('execution_date')
    # If manually triggered, use current date
    if logical_date is None:
        logical_date = datetime.now()
        logging.info(f"No logical_date found, using current date: {logical_date}")
    
    # Connect to local database
    local_hook = PostgresHook(postgres_conn_id='airflow_db')
    local_conn = local_hook.get_conn()
    local_cursor = local_conn.cursor()
    
    # Use ALL hardcoded zip codes
    zip_codes_to_process = list(GREATER_LA_ZIP_CODES.keys())
    
    logging.info(f"Processing {len(zip_codes_to_process)} zip codes for air quality data")
    
    total_records = 0
    failed_requests = 0
    
    # Fetch data for 2 specific days: yesterday (day 1) and 4 days ago (day 4)
    # This gives us ~200 total requests (100 zips × 2 days) - well under 500/hour limit
    for day_offset in [1, 4]:  # 1=yesterday, 4=4 days ago
        target_date = logical_date - timedelta(days=day_offset)
        date_str = target_date.strftime('%Y-%m-%d')
        
        logging.info(f"Processing date: {date_str} (offset={day_offset})")
        
        for zip_code in zip_codes_to_process:
            try:
                # Fetch data from AirNow API using zip code
                air_data = fetch_airnow_data(zip_code, date_str)
                
                if not air_data:
                    failed_requests += 1
                    continue
                
                # Store each record in database
                for record in air_data:
                    insert_sql = """
                    INSERT INTO daily_air_quality (
                        zip_code, date_forecast, date_issue, reporting_area, 
                        state_code, latitude, longitude, parameter_name, 
                        aqi, category_number, category_name, action_day, discussion
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (zip_code, date_forecast, parameter_name) 
                    DO UPDATE SET
                        date_issue = EXCLUDED.date_issue,
                        reporting_area = EXCLUDED.reporting_area,
                        state_code = EXCLUDED.state_code,
                        latitude = EXCLUDED.latitude,
                        longitude = EXCLUDED.longitude,
                        aqi = EXCLUDED.aqi,
                        category_number = EXCLUDED.category_number,
                        category_name = EXCLUDED.category_name,
                        action_day = EXCLUDED.action_day,
                        discussion = EXCLUDED.discussion,
                        created_at = CURRENT_TIMESTAMP
                    """
                    
                    # Parse action_day (convert to boolean)
                    action_day = record.get('ActionDay', '').lower() in ['true', '1', 'yes']
                    
                    local_cursor.execute(insert_sql, (
                        zip_code,
                        record.get('DateForecast'),
                        record.get('DateIssue'),
                        record.get('ReportingArea'),
                        record.get('StateCode'),
                        float(record.get('Latitude', 0)) if record.get('Latitude') else 0,
                        float(record.get('Longitude', 0)) if record.get('Longitude') else 0,
                        record.get('ParameterName'),
                        int(record.get('AQI', 0)) if record.get('AQI') else None,
                        int(record.get('CategoryNumber', 0)) if record.get('CategoryNumber') else None,
                        record.get('CategoryName'),
                        action_day,
                        record.get('Discussion')
                    ))
                    total_records += 1
                
                local_conn.commit()
                logging.info(f"Stored data for {zip_code} on {date_str}")
                
                # Rate limiting - AirNow API has 500 requests/hour limit
                # 8 sec spacing ensures we stay under the limit
                time.sleep(8.0)
                
            except Exception as e:
                logging.error(f"Error processing {zip_code} for {date_str}: {str(e)}")
                local_conn.rollback()
                failed_requests += 1
                continue
    
    local_cursor.close()
    local_conn.close()
    
    logging.info(f"Air quality data collection complete. Total records: {total_records}, Failed: {failed_requests}")

def calculate_aqi_score(avg_aqi: float) -> tuple:
    """
    Convert average AQI to score (1-4) based on EPA strata.
    
    Args:
        avg_aqi: 10-day average AQI value
    
    Returns:
        Tuple of (score, label)
    """
    if avg_aqi <= 50:
        return (1, "Great")
    elif avg_aqi <= 100:
        return (2, "Okay")
    elif avg_aqi <= 150:
        return (3, "Poor")
    else:
        return (4, "Very Bad")


def calculate_3day_averages_and_scores(**context):
    """
    Calculate average AQI for each zip code from the 2 data points we fetched
    (yesterday and 4 days ago) and store in zip_codes table.
    """
    # Airflow 3: Use logical_date instead of execution_date
    logical_date = context.get('logical_date') or context.get('execution_date')
    # If manually triggered, use current date
    if logical_date is None:
        logical_date = datetime.now()
        logging.info(f"No logical_date found, using current date: {logical_date}")
    
    # Calculate from all fetched data: yesterday (day 1) through 4 days ago (day 4)
    start_date = logical_date - timedelta(days=4)  # 4 days ago
    end_date = logical_date - timedelta(days=1)    # yesterday (exclude today)
    
    hook = PostgresHook(postgres_conn_id='airflow_db')
    conn = hook.get_conn()
    cursor = conn.cursor()
    
    # Calculate 3-day averages for each zip code
    calculate_sql = """
    SELECT 
        daq.zip_code,
        zcm.latitude,
        zcm.longitude,
        COALESCE(zcm.city, 'Los Angeles') as city,
        COALESCE(zcm.state, 'CA') as state,
        AVG(daq.aqi) as avg_aqi,
        COUNT(*) as data_points
    FROM daily_air_quality daq
    LEFT JOIN zip_code_mapping zcm ON daq.zip_code = zcm.zip_code
    WHERE daq.date_forecast >= %s
        AND daq.date_forecast <= %s
        AND daq.aqi IS NOT NULL
    GROUP BY daq.zip_code, zcm.latitude, zcm.longitude, zcm.city, zcm.state
    """
    
    cursor.execute(calculate_sql, (start_date.date(), end_date.date()))
    results = cursor.fetchall()
    
    # Insert or update zip_codes table
    for row in results:
        zip_code, latitude, longitude, city, state, avg_aqi, data_points = row
        
        # Calculate score
        score, label = calculate_aqi_score(avg_aqi)
        
        insert_sql = """
        INSERT INTO zip_codes (
            zip_code, latitude, longitude, city, state,
            aqi_3day_avg, aqi_score, score_label, 
            last_updated, data_points_count
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP, %s)
        ON CONFLICT (zip_code) DO UPDATE SET
            latitude = EXCLUDED.latitude,
            longitude = EXCLUDED.longitude,
            city = EXCLUDED.city,
            state = EXCLUDED.state,
            aqi_3day_avg = EXCLUDED.aqi_3day_avg,
            aqi_score = EXCLUDED.aqi_score,
            score_label = EXCLUDED.score_label,
            last_updated = CURRENT_TIMESTAMP,
            data_points_count = EXCLUDED.data_points_count
        """
        
        cursor.execute(insert_sql, (
            zip_code, latitude, longitude, city, state,
            round(avg_aqi, 2), score, label, data_points
        ))
    
    conn.commit()
    cursor.close()
    conn.close()
    
    logging.info(f"Calculated 3-day averages and scores for {len(results)} zip codes")


def get_supabase_connection():
    """
    Get Supabase database connection using configured credentials or Airflow connection.
    
    Returns:
        Tuple of (connection, cursor)
    """
    # Option 1: Use hardcoded credentials (if configured)
    if all([SUPABASE_HOST, SUPABASE_DATABASE, SUPABASE_USER, SUPABASE_PASSWORD]):
        import psycopg2
        conn = psycopg2.connect(
            host=SUPABASE_HOST,
            database=SUPABASE_DATABASE,
            user=SUPABASE_USER,
            password=SUPABASE_PASSWORD,
            port=SUPABASE_PORT or 5432
        )
        logging.info("Connected to Supabase using hardcoded credentials")
        return conn, conn.cursor()
    # Option 2: Use Airflow connection
    else:
        hook = PostgresHook(postgres_conn_id='supabase_db')
        conn = hook.get_conn()
        logging.info("Connected to Supabase using Airflow connection 'supabase_db'")
        return conn, conn.cursor()


def sync_to_supabase(**context):
    """
    Sync the zip_codes table from local PostgreSQL to Supabase.
    """
    try:
        # Get data from local PostgreSQL
        local_hook = PostgresHook(postgres_conn_id='airflow_db')
        local_conn = local_hook.get_conn()
        local_cursor = local_conn.cursor()
        
        local_cursor.execute("""
            SELECT zip_code, latitude, longitude, city, state,
                   aqi_3day_avg, aqi_score, score_label, 
                   last_updated, data_points_count
            FROM zip_codes
        """)
        
        zip_data = local_cursor.fetchall()
        local_cursor.close()
        local_conn.close()
        
        # Connect to Supabase
        supabase_conn, supabase_cursor = get_supabase_connection()
        
        # Ensure table exists in Supabase
        create_table_sql = """
        CREATE TABLE IF NOT EXISTS zip_codes (
            zip_code TEXT PRIMARY KEY,
            latitude REAL,
            longitude REAL,
            city TEXT,
            state TEXT,
            aqi_3day_avg REAL,
            aqi_score INTEGER,
            score_label TEXT,
            last_updated TIMESTAMP,
            data_points_count INTEGER
        );
        """
        supabase_cursor.execute(create_table_sql)
        
        # Migrate old column name if it exists
        migrate_column_sql = """
        DO $$ 
        BEGIN
            IF EXISTS (
                SELECT 1 FROM information_schema.columns 
                WHERE table_name = 'zip_codes' AND column_name = 'aqi_10day_avg'
            ) THEN
                ALTER TABLE zip_codes RENAME COLUMN aqi_10day_avg TO aqi_3day_avg;
            END IF;
        END $$;
        """
        supabase_cursor.execute(migrate_column_sql)
        
        # Insert/update with actual AQI data
        for row in zip_data:
            insert_sql = """
            INSERT INTO zip_codes (
                zip_code, latitude, longitude, city, state,
                aqi_3day_avg, aqi_score, score_label, 
                last_updated, data_points_count
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (zip_code) DO UPDATE SET
                latitude = EXCLUDED.latitude,
                longitude = EXCLUDED.longitude,
                city = EXCLUDED.city,
                state = EXCLUDED.state,
                aqi_3day_avg = EXCLUDED.aqi_3day_avg,
                aqi_score = EXCLUDED.aqi_score,
                score_label = EXCLUDED.score_label,
                last_updated = EXCLUDED.last_updated,
                data_points_count = EXCLUDED.data_points_count
            """
            supabase_cursor.execute(insert_sql, row)
        
        supabase_conn.commit()
        supabase_cursor.close()
        supabase_conn.close()
        
        logging.info(f"Successfully synced {len(zip_data)} zip codes to Supabase")
        
    except Exception as e:
        logging.error(f"Error syncing to Supabase: {str(e)}")
        logging.info("Skipping Supabase sync - ensure 'supabase_db' connection is configured")


# Define the DAG
with DAG(
    'air_quality_pipeline',
    default_args=default_args,
    description='LA air quality pipeline: AirNow AQI data for all Greater LA zip codes',
    schedule=timedelta(days=1),  # Run daily (Airflow 3.0+)
    start_date=datetime(2024, 1, 1),
    catchup=False,  # Don't run for past dates
    tags=['air_quality', 'health', 'airnow', 'los_angeles'],
) as dag:

    # Task 1: Create all necessary tables
    create_tables_task = PythonOperator(
        task_id='create_tables',
        python_callable=create_tables,
    )

    # Task 2: Initialize zip code mapping with all Greater LA zip codes
    init_zip_mapping_task = PythonOperator(
        task_id='initialize_zip_code_mapping',
        python_callable=initialize_zip_code_mapping,
    )

    # Task 3: Fetch and store air quality data for past 10 days
    fetch_air_quality_task = PythonOperator(
        task_id='fetch_and_store_air_quality',
        python_callable=fetch_and_store_air_quality,
        execution_timeout=timedelta(hours=3),  # Longer timeout for many zip codes
    )

    # Task 4: Calculate 10-day averages and AQI scores
    calculate_averages_task = PythonOperator(
        task_id='calculate_3day_averages_and_scores',
        python_callable=calculate_3day_averages_and_scores,
    )

    # Task 5: Sync zip_codes to Supabase
    sync_supabase_task = PythonOperator(
        task_id='sync_zip_codes_to_supabase',
        python_callable=sync_to_supabase,
    )

    # Set up task dependencies - simplified linear flow
    create_tables_task >> init_zip_mapping_task >> fetch_air_quality_task >> calculate_averages_task >> sync_supabase_task