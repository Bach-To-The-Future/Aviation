import os
import json
import random
import boto3
import logging
from datetime import datetime, timezone

from fault_injection import inject_faults

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')


class ServiceDataQualityValidator:
    """Validates service data quality across 6 dimensions"""
    
    @staticmethod
    def validate_service(service):
        errors = []
        warnings = []
        
        # COMPLETENESS
        required_fields = ['service_id', 'service_name', 'base_price_usd', 'category']
        for field in required_fields:
            if not service.get(field):
                errors.append(f"Missing required field: {field}")
        
        # VALIDITY: Service ID format
        service_id = service.get('service_id', '')
        if service_id and not service_id.startswith('SVC'):
            warnings.append(f"Service ID should start with SVC: {service_id}")
        
        # ACCURACY: Price validation
        try:
            price = float(service.get('base_price_usd', 0))
            if price < 0:
                errors.append(f"Negative price: {price}")
            elif price > 1000:
                warnings.append(f"Unusually high price: ${price}")
            elif price < 1:
                warnings.append(f"Unusually low price: ${price}")
        except (ValueError, TypeError):
            errors.append("Invalid price format")
        
        # VALIDITY: Category validation
        valid_categories = ['In-Flight', 'Ground Services', 'Premium', 'Special Assistance', 'Baggage']
        category = service.get('category')
        if category and category not in valid_categories:
            warnings.append(f"Unusual category: {category}")
        
        # CONSISTENCY: Price vs category alignment
        if category == 'Premium' and price < 50:
            warnings.append(f"Premium service with low price: ${price}")
        elif category == 'Special Assistance' and price > 100:
            warnings.append(f"Assistance service with high price: ${price}")
        
        return errors, warnings


def generate_services_data():
    """
    Generate a comprehensive list of unique in-flight services with enhanced data quality.
    
    ACCURACY improvements:
    - Realistic price ranges per service type
    - Proper categorization
    - Detailed descriptions
    """
    
    # ACCURACY: Define services with realistic specifications
    service_definitions = [
        {
            "id": "SVC001", "name": "Economy Meal", "category": "In-Flight",
            "price_range": (8, 15), "description": "Standard economy class meal with beverage"
        },
        {
            "id": "SVC002", "name": "Premium Meal", "category": "Premium",
            "price_range": (20, 35), "description": "Enhanced meal service with multiple courses"
        },
        {
            "id": "SVC003", "name": "Alcoholic Beverage", "category": "In-Flight",
            "price_range": (6, 12), "description": "Beer, wine, or spirits"
        },
        {
            "id": "SVC004", "name": "Non-Alcoholic Beverage", "category": "In-Flight",
            "price_range": (3, 6), "description": "Soft drinks, juice, coffee, or tea"
        },
        {
            "id": "SVC005", "name": "WiFi - 1 Hour", "category": "In-Flight",
            "price_range": (5, 10), "description": "One hour of in-flight internet access"
        },
        {
            "id": "SVC006", "name": "WiFi - Full Flight", "category": "In-Flight",
            "price_range": (15, 25), "description": "Unlimited internet access for entire flight"
        },
        {
            "id": "SVC007", "name": "Comfort Seat Upgrade", "category": "Premium",
            "price_range": (30, 80), "description": "Extra legroom seat upgrade"
        },
        {
            "id": "SVC008", "name": "Business Class Upgrade", "category": "Premium",
            "price_range": (150, 400), "description": "Upgrade to business class cabin"
        },
        {
            "id": "SVC009", "name": "Duty Free - Spirits", "category": "In-Flight",
            "price_range": (20, 80), "description": "Tax-free alcoholic beverages"
        },
        {
            "id": "SVC010", "name": "Duty Free - Perfume", "category": "In-Flight",
            "price_range": (30, 150), "description": "Tax-free fragrances and cosmetics"
        },
        {
            "id": "SVC011", "name": "Duty Free - Electronics", "category": "In-Flight",
            "price_range": (50, 300), "description": "Tax-free electronic devices and accessories"
        },
        {
            "id": "SVC012", "name": "Extra Baggage - 23kg", "category": "Baggage",
            "price_range": (50, 100), "description": "Additional checked baggage allowance"
        },
        {
            "id": "SVC013", "name": "Overweight Baggage Fee", "category": "Baggage",
            "price_range": (75, 150), "description": "Fee for baggage exceeding weight limit"
        },
        {
            "id": "SVC014", "name": "Lounge Access", "category": "Ground Services",
            "price_range": (35, 65), "description": "Single-visit airport lounge access"
        },
        {
            "id": "SVC015", "name": "Priority Boarding", "category": "Ground Services",
            "price_range": (15, 35), "description": "Board aircraft before general passengers"
        },
        {
            "id": "SVC016", "name": "Fast Track Security", "category": "Ground Services",
            "price_range": (20, 45), "description": "Expedited security screening"
        },
        {
            "id": "SVC017", "name": "Travel Insurance - Domestic", "category": "Ground Services",
            "price_range": (15, 40), "description": "Coverage for domestic flight disruptions"
        },
        {
            "id": "SVC018", "name": "Travel Insurance - International", "category": "Ground Services",
            "price_range": (40, 100), "description": "Comprehensive international travel coverage"
        },
        {
            "id": "SVC019", "name": "Unaccompanied Minor Service", "category": "Special Assistance",
            "price_range": (50, 100), "description": "Escort and supervision for child traveling alone"
        },
        {
            "id": "SVC020", "name": "Pet Transport - Cabin", "category": "Special Assistance",
            "price_range": (75, 125), "description": "Small pet in cabin carrier"
        },
        {
            "id": "SVC021", "name": "Pet Transport - Cargo", "category": "Special Assistance",
            "price_range": (150, 300), "description": "Large pet in cargo hold"
        },
        {
            "id": "SVC022", "name": "Wheelchair Assistance", "category": "Special Assistance",
            "price_range": (0, 0), "description": "Complimentary wheelchair service"
        },
        {
            "id": "SVC023", "name": "Medical Assistance", "category": "Special Assistance",
            "price_range": (50, 150), "description": "Special medical equipment or escort"
        },
        {
            "id": "SVC024", "name": "In-Flight Entertainment Premium", "category": "In-Flight",
            "price_range": (10, 20), "description": "Premium movie and TV content"
        },
        {
            "id": "SVC025", "name": "Blanket & Pillow Set", "category": "In-Flight",
            "price_range": (5, 12), "description": "Comfort items for your flight"
        },
        {
            "id": "SVC026", "name": "Amenity Kit", "category": "Premium",
            "price_range": (15, 30), "description": "Travel essentials and toiletries"
        },
        {
            "id": "SVC027", "name": "Special Meal Request", "category": "In-Flight",
            "price_range": (0, 10), "description": "Dietary restriction accommodations"
        },
        {
            "id": "SVC028", "name": "Seat Selection - Standard", "category": "Ground Services",
            "price_range": (10, 25), "description": "Choose your preferred seat"
        },
        {
            "id": "SVC029", "name": "Seat Selection - Exit Row", "category": "Ground Services",
            "price_range": (25, 50), "description": "Extra legroom exit row seat"
        },
        {
            "id": "SVC030", "name": "Lost Luggage Insurance", "category": "Baggage",
            "price_range": (10, 30), "description": "Coverage for lost or delayed baggage"
        },
    ]

    data = []
    seen_ids = set()
    
    for svc_def in service_definitions:
        # UNIQUENESS: Ensure no duplicate service IDs
        if svc_def['id'] in seen_ids:
            logging.error(f"Duplicate service ID detected: {svc_def['id']}")
            continue
        seen_ids.add(svc_def['id'])
        
        # ACCURACY: Price variation within realistic range
        low, high = svc_def['price_range']
        if low == high == 0:
            base_price = 0.0  # Free service
        else:
            base_price = round(random.uniform(low, high), 2)
        
        service = {
            "service_id": svc_def['id'],
            "service_name": svc_def['name'],
            "base_price_usd": base_price,
            "description": svc_def['description'],
            "category": svc_def['category'],
            # COMPLETENESS: Additional metadata
            "currency": "USD",
            "taxable": base_price > 0,
            "availability": random.choice(["all_flights", "international_only", "long_haul_only"]) if base_price > 50 else "all_flights",
            # TIMELINESS
            "created_at": datetime.now(timezone.utc).isoformat(),
            "data_quality_version": "2.0"
        }

        service = inject_faults(service, "services")
        # Validate
        errors, warnings = ServiceDataQualityValidator.validate_service(service)
        if errors:
            logging.error(f"Service validation errors for {svc_def['id']}: {errors}")
            continue
        if warnings:
            logging.warning(f"Service validation warnings for {svc_def['id']}: {warnings}")
        
        data.append(service)
    
    # Calculate quality metrics
    total_errors = 0
    total_warnings = 0
    for service in data:
        errors, warnings = ServiceDataQualityValidator.validate_service(service)
        total_errors += len(errors)
        total_warnings += len(warnings)
    
    quality_score = max(0, 1.0 - (total_errors * 0.1 + total_warnings * 0.02))
    
    return {
        "pagination": {
            "limit": len(data),
            "offset": 0,
            "count": len(data),
            "total": len(data)
        },
        "metadata": {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "data_quality_version": "2.0",
            "quality_score": round(quality_score, 3),
            "validation_errors": total_errors,
            "validation_warnings": total_warnings,
            "total_categories": len(set(s['category'] for s in data)),
            "free_services": sum(1 for s in data if s['base_price_usd'] == 0),
            "premium_services": sum(1 for s in data if s['category'] == 'Premium')
        },
        "data": data
    }


if __name__ == "__main__":
    bucket_name = os.getenv('BUCKET_NAME', 'aviation-data')
    services_prefix = "raw/services/"

    minio_client = boto3.client(
        's3',
        endpoint_url=os.getenv('MINIO_ENDPOINT', 'http://minio:9000'),
        aws_access_key_id=os.getenv('MINIO_ACCESS_KEY', 'minio_user'),
        aws_secret_access_key=os.getenv('MINIO_SECRET_KEY', 'minio_password')
    )

    try:
        try:
            minio_client.create_bucket(Bucket=bucket_name)
        except minio_client.exceptions.ClientError as e:
            if e.response['Error']['Code'] != 'BucketAlreadyOwnedByYou':
                raise

        services_data = generate_services_data()
        file_name = f"{services_prefix}services.json"

        minio_client.put_object(
            Bucket=bucket_name,
            Key=file_name,
            Body=json.dumps(services_data, indent=2).encode('utf-8')
        )

        logging.info(f"Services data saved to s3a://{bucket_name}/{file_name}")
        logging.info(f"Quality Score: {services_data['metadata']['quality_score']}")
        logging.info(f"Generated {services_data['pagination']['count']} validated services")
        logging.info(f"Categories: {services_data['metadata']['total_categories']}, "
                    f"Free: {services_data['metadata']['free_services']}, "
                    f"Premium: {services_data['metadata']['premium_services']}")

    except Exception as e:
        logging.error(f"Error generating Services: {e}")
        exit(1)