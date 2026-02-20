"""@bruin

name: ingestion.trips
connection: duckdb-default

materialization:
  type: table
  strategy: append
image: python:3.11

columns:
  - name: pickup_datetime
    type: timestamp
    description: When the meter was engaged
  - name: dropoff_datetime
    type: timestamp
    description: When the meter was disengaged

@bruin"""

import os
import json
import pandas as pd
from datetime import datetime
import requests
from io import BytesIO
from dateutil.relativedelta import relativedelta

def generate_months_to_ingest(start_date: str, end_date: str):
    # Just remove the 'Z' and parse as naive datetime
    start_date = datetime.fromisoformat(start_date.replace('Z', ''))
    end_date = datetime.fromisoformat(end_date.replace('Z', ''))
    
    # Ensure we start from the first day of the month
    start_date = start_date.replace(day=1)

    months = []
    current_date = start_date
    while current_date <= end_date:
        months.append((current_date.year, current_date.month))
        current_date += relativedelta(months=1)
    return months

def build_parquet_url(taxi_type: str, year: int, month: int):
    base_url = r"https://d37ci6vzurychx.cloudfront.net/trip-data/"
    return f"{base_url}{taxi_type}_tripdata_{year}-{month:02d}.parquet"

def remove_timezone(df):
    """Convert ALL datetime columns to strings to avoid Arrow timezone issues"""
    print("Converting datetime columns to strings...")
    
    # Find all datetime columns
    datetime_cols = []
    for col in df.columns:
        if pd.api.types.is_datetime64_any_dtype(df[col]):
            datetime_cols.append(col)
            print(f"  Converting {col} to string")
            df[col] = df[col].astype(str)
    
    print(f"Converted {len(datetime_cols)} datetime columns to strings")
    return df

def rename_columns(df):
    """Rename specific columns to match the expected schema"""
    print("Renaming columns...")
    
    column_mapping = {
        'tpep_pickup_datetime': 'pickup_datetime',
        'tpep_dropoff_datetime': 'dropoff_datetime',
        'PULocationID': 'pickup_location_id',
        'DOLocationID': 'dropoff_location_id',
    }
    
    # Check which columns exist in the dataframe
    columns_to_rename = {old: new for old, new in column_mapping.items() if old in df.columns}
    
    if columns_to_rename:
        df = df.rename(columns=columns_to_rename)
        print(f"Renamed columns: {columns_to_rename}")
    else:
        print("No columns needed renaming")
    
    return df

def fetch_trip_data(taxi_type: str, year: int, month: int):
    url = build_parquet_url(taxi_type, year, month)
    print(f'Fetching data from {url}')

    try: 
        response = requests.get(url, timeout=15)
        response.raise_for_status()
        df = pd.read_parquet(BytesIO(response.content))
        
        # Rename columns first
        df = rename_columns(df)
        
        # Convert ALL datetime columns to strings (nuclear option)
        df = remove_timezone(df)
        
        # Add metadata columns
        df['taxi_type'] = taxi_type
        df['ingestion_date'] = datetime.now().date()
        
        print(f'{len(df)} rows')
        return df
        
    except Exception as e:
        print(f'Error: {e}')
        return None
    
def materialize():
    start_date = os.environ["BRUIN_START_DATE"]
    end_date = os.environ["BRUIN_END_DATE"]
    taxi_types = json.loads(os.environ["BRUIN_VARS"]).get("taxi_types", ["yellow"])

    print(f'Fetching {taxi_types} taxi data from {start_date} to {end_date}')

    months = generate_months_to_ingest(start_date, end_date)
    print(f'Months to process: {months}')

    dataframes = []
    for taxi_type in taxi_types: 
        for year, month in months: 
            df = fetch_trip_data(taxi_type, year, month)
            if df is not None: 
                dataframes.append(df)
    
    print(f'Successfully fetched {len(dataframes)} files')

    if not dataframes:
        print("No data was fetched. Returning empty DataFrame.")
        return pd.DataFrame()

    final_dataframe = pd.concat(dataframes, ignore_index=True)
    
    # Final check: ensure no datetime columns remain
    print("Performing final data type check...")
    for col in final_dataframe.columns:
        if pd.api.types.is_datetime64_any_dtype(final_dataframe[col]):
            print(f"  WARNING: {col} is still datetime! Converting to string...")
            final_dataframe[col] = final_dataframe[col].astype(str)

    print(f'Final dataframe has {len(final_dataframe):,} rows')
    print(f"Column types: {final_dataframe.dtypes}")
    return final_dataframe