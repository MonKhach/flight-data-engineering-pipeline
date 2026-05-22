import requests
import json
import boto3
from datetime import datetime

# 1. Initialize S3 client connected to local MinIO instance
s3_client = boto3.client(
    's3',
    endpoint_url='http://minio:9000', # MinIO API port
    aws_access_key_id='admin',            # Root username
    aws_secret_access_key='password123',  # Root password
    region_name='us-east-1'               # Required parameter for Boto3 configuration
)

bucket_name = 'flights-raw' # Targeted target bucket

# 2. OpenSky API configuration for USA geographical bounds (Bounding Box)
url = "https://opensky-network.org/api/states/all"
params = {
    'lamin': 24.0,   # Southern bound
    'lamax': 49.5,   # Northern bound
    'lomin': -125.0, # Western bound
    'lomax': -66.9   # Eastern bound
}

def fetch_and_store_flights():
    print("Sending request to OpenSky API for USA airspace...")
    try:
        # Send GET request with spatial filtering parameters
        response = requests.get(url, params=params)
        
        # Check if the HTTP request was successful (Status 200 OK)
        if response.status_code == 200:
            data = response.json()
            flights = data.get('states', [])
            
            if flights:
                print(f"Successfully retrieved data for {len(flights)} aircraft.")
                
                # Generate a unique filename using the current timestamp (e.g., usa_flights_20260516_224500.json)
                timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
                file_name = f"usa_flights_{timestamp}.json"
                
                # Upload the extracted JSON array directly into MinIO
                s3_client.put_object(
                    Bucket=bucket_name,
                    Key=file_name,
                    Body=json.dumps(flights),
                    ContentType='application/json'
                )
                print(f"Connecting to local MinIO storage at http://localhost:9000...")
                print(f"✅ Data successfully stored in MinIO as '{file_name}'")
            else:
                print("No aircraft found within the specified boundaries at this time.")
        else:
            print(f"API Error occurred. Status Code: {response.status_code}")
            
    except Exception as e:
        print(f"An unexpected error occurred during ingestion: {e}")

# Execute the pipeline step
fetch_and_store_flights()