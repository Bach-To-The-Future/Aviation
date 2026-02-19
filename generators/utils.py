import json

def load_json_from_minio(minio_client, bucket_name, prefix):
    """
    Load all JSON files under the given prefix in MinIO/S3 and combine their 'data' lists.
    Example usage:
        airports = load_json_from_minio(minio_client, "aviation-data", "raw/airports/")
    """
    try:
        paginator = minio_client.get_paginator('list_objects_v2')
        all_data = []
        for page in paginator.paginate(Bucket=bucket_name, Prefix=prefix):
            for obj in page.get('Contents', []):
                response = minio_client.get_object(Bucket=bucket_name, Key=obj['Key'])
                content = response['Body'].read().decode('utf-8')
                file_data = json.loads(content)
                if 'data' in file_data:
                    all_data.extend(file_data['data'])
        if not all_data:
            raise FileNotFoundError(f"No data found under prefix '{prefix}' in bucket '{bucket_name}'")
        return all_data
    except Exception as e:
        raise RuntimeError(f"Error loading JSON from prefix '{prefix}' in '{bucket_name}': {e}")
