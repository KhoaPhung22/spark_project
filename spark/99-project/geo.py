import IP2Location
from pyspark.sql.functions import udf
from pyspark.sql.types import StructType, StructField, StringType
from pyspark import SparkFiles
import os

_db = None

def get_database():
    global _db
    if _db is None:
        bin_path = SparkFiles.get("IP2LOCATION-LITE-DB1.BIN")
        print(f"[DEBUG] Resolved BIN path: {bin_path}")  # This will appear in executor logs
        
        if not os.path.exists(bin_path):
            print(f"[ERROR] BIN file not found at {bin_path}")
            return None

        try:
            _db = IP2Location.IP2Location()
            _db.open(bin_path)
            print(f"[INFO] IP2Location DB opened successfully from {bin_path}")
        except Exception as e:
            print(f"[ERROR] Failed to open IP2Location DB: {e}")
            _db = None
    return _db

def ip_to_location(ip):
    if not ip:
        return None
    try:
        db = get_database()
        if db is None:
            return None
        rec = db.get_all(ip)
        if rec is None:
            return None
        return {
            "country": rec.country_long or "",
            "region": rec.region or "",
            "city": rec.city or "",
            "latitude": str(rec.latitude) if rec.latitude else "",
            "longitude": str(rec.longitude) if rec.longitude else ""
        }
    except Exception as e:
        # Log the error (only on the executor)
        print(f"[ERROR] IP lookup failed for {ip}: {e}")
        return None

location_schema = StructType([
    StructField("country", StringType(), True),
    StructField("region", StringType(), True),
    StructField("city", StringType(), True),
    StructField("latitude", StringType(), True),
    StructField("longitude", StringType(), True)
])

location_udf = udf(ip_to_location, location_schema)