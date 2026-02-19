import json
import os
import random
import logging
import boto3
from faker import Faker
from datetime import datetime, timedelta, timezone

from fault_injection import inject_faults
from utils import load_json_from_minio

fake = Faker()
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")

# Flight crew roles with realistic distributions and requirements
FLIGHT_CREW_ROLES = {
    "Captain": {
        "ratio": 0.15,
        "min_experience": 10,
        "certifications": ["ATP", "Type Rating"],
        "base_salary_range": (150000, 300000)
    },
    "First Officer": {
        "ratio": 0.15,
        "min_experience": 3,
        "certifications": ["Commercial Pilot", "Type Rating"],
        "base_salary_range": (80000, 150000)
    },
    "Purser": {
        "ratio": 0.10,
        "min_experience": 5,
        "certifications": ["Senior Cabin Crew"],
        "base_salary_range": (50000, 75000)
    },
    "Flight Attendant": {
        "ratio": 0.60,
        "min_experience": 0,
        "certifications": ["Cabin Crew"],
        "base_salary_range": (35000, 55000)
    }
}


class EmployeeDataQualityValidator:
    """Validates employee data quality across 6 dimensions"""

    @staticmethod
    def validate_employee(employee):
        errors = []
        warnings = []

        required_fields = ['employee_id', 'name', 'role', 'email', 'hire_date',
                           'airline', 'status', 'experience_years']
        for field in required_fields:
            if not employee.get(field):
                errors.append(f"Missing required field: {field}")

        emp_id = employee.get('employee_id', '')
        if emp_id and not emp_id.startswith('E'):
            warnings.append(f"Employee ID should start with E: {emp_id}")

        email = employee.get('email', '')
        if email and '@' not in email:
            errors.append(f"Invalid email format: {email}")

        try:
            experience = int(employee.get('experience_years', 0))
            if experience < 0 or experience > 50:
                errors.append(f"Invalid experience years: {experience}")

            hire_date = employee.get('hire_date')
            if hire_date:
                hire_dt = datetime.fromisoformat(hire_date.replace('Z', '+00:00'))
                years_since_hire = (datetime.now(timezone.utc) - hire_dt).days // 365

                if experience > years_since_hire + 5:
                    warnings.append(
                        f"Experience ({experience}y) exceeds time since hire ({years_since_hire}y)"
                    )
        except (ValueError, TypeError) as e:
            errors.append(f"Invalid experience format: {e}")

        role = employee.get('role')
        if role in FLIGHT_CREW_ROLES:
            min_exp = FLIGHT_CREW_ROLES[role]['min_experience']
            if int(employee.get('experience_years', 0)) < min_exp:
                warnings.append(f"{role} typically requires {min_exp}+ years")

        valid_statuses = ['Active', 'On Leave', 'Training', 'Suspended', 'Terminated']
        if employee.get('status') not in valid_statuses:
            warnings.append(f"Unusual status: {employee.get('status')}")

        hire_date = employee.get('hire_date')
        if hire_date:
            try:
                hire_dt = datetime.fromisoformat(hire_date.replace('Z', '+00:00'))
                if hire_dt > datetime.now(timezone.utc):
                    errors.append("Hire date in the future")
                if hire_dt.year < 1970:
                    warnings.append(f"Very old hire date: {hire_dt.year}")
            except ValueError:
                errors.append(f"Invalid hire date format: {hire_date}")

        return errors, warnings


def generate_flight_employees(airlines, num_per_airline=40):
    """
    Generate flight crew employees with per-airline seniority numbers.
    Each airline maintains its own seniority list starting at 1,
    reflecting real-world collective bargaining and career progression.
    """
    employees = []
    global_employee_counter = 10000  # unique employee IDs across the platform

    for airline in airlines:
        airline_name = airline['airline_name']
        airline_iata = airline['iata_code']
        airline_icao = airline['icao_code']
        base_airport = airline.get('hub_code', 'ORD')

        # Per-airline seniority resets to 1 for each carrier
        airline_seniority = 1

        role_counts = {}
        remaining = num_per_airline
        for role, specs in FLIGHT_CREW_ROLES.items():
            count = int(num_per_airline * specs['ratio'])
            role_counts[role] = count
            remaining -= count
        role_counts['Flight Attendant'] += remaining

        for role, count in role_counts.items():
            role_specs = FLIGHT_CREW_ROLES[role]

            for _ in range(count):
                min_exp = role_specs['min_experience']
                max_exp = min_exp + 25
                experience_years = random.randint(min_exp, max_exp)

                years_at_airline = random.randint(1, max(1, experience_years))
                hire_date = datetime.now(timezone.utc) - timedelta(days=years_at_airline * 365)

                name = fake.name()
                # Build email without nested f-string quotes
                airline_slug = airline_name.lower().replace(' ', '').replace("'", '')
                name_slug = name.lower().replace(' ', '').replace("'", '')
                email = name_slug + "@" + airline_slug + ".com"

                certifications = role_specs['certifications']
                cert_level = random.choice(certifications) if certifications else "Basic"

                if years_at_airline < 1:
                    status = random.choices(
                        ['Active', 'Training', 'On Leave'], weights=[0.7, 0.2, 0.1]
                    )[0]
                else:
                    status = random.choices(
                        ['Active', 'On Leave', 'Training'], weights=[0.92, 0.05, 0.03]
                    )[0]

                salary_low, salary_high = role_specs['base_salary_range']
                # Salary scales with seniority
                seniority_factor = min(1.0, years_at_airline / 20.0)
                salary = round(salary_low + (salary_high - salary_low) * seniority_factor, -3)

                employee = {
                    "employee_id": f"E{global_employee_counter}",
                    "name": name,
                    "role": role,
                    "email": email,
                    "phone": fake.phone_number(),
                    "hire_date": hire_date.isoformat(),
                    "airline": airline_name,
                    "iata": airline_iata,
                    "icao": airline_icao,
                    "base_airport": base_airport,
                    "status": status,
                    "certification_level": cert_level,
                    "experience_years": experience_years,
                    "years_at_airline": years_at_airline,
                    # Per-airline seniority — used for crew scheduling priority
                    "seniority_number": airline_seniority,
                    "annual_salary_usd": int(salary),
                    "employee_type": "Flight Crew",
                    "last_training_date": (
                        datetime.now(timezone.utc) - timedelta(days=random.randint(30, 365))
                    ).isoformat(),
                    "next_training_due": (
                        datetime.now(timezone.utc) + timedelta(days=random.randint(1, 180))
                    ).isoformat(),
                    "created_at": datetime.now(timezone.utc).isoformat(),
                    "data_quality_version": "2.0"
                }

                employee = inject_faults(employee, "employees")
                global_employee_counter += 1
                airline_seniority += 1
                employees.append(employee)

    return employees


def generate_employees_data(airlines, num_per_airline=40):
    """Generate and validate employee data."""
    employees = generate_flight_employees(airlines, num_per_airline)

    validation_errors = 0
    validation_warnings = 0
    validated_employees = []

    for emp in employees:
        errors, warnings = EmployeeDataQualityValidator.validate_employee(emp)
        if errors:
            logging.error(f"Employee validation errors for {emp['employee_id']}: {errors}")
            validation_errors += len(errors)
            continue
        if warnings:
            logging.warning(f"Employee validation warnings for {emp['employee_id']}: {warnings}")
            validation_warnings += len(warnings)
        validated_employees.append(emp)

    quality_score = max(0, 1.0 - (validation_errors * 0.1 + validation_warnings * 0.02))

    role_breakdown = {}
    status_breakdown = {}
    for emp in validated_employees:
        role_breakdown[emp['role']] = role_breakdown.get(emp['role'], 0) + 1
        status_breakdown[emp['status']] = status_breakdown.get(emp['status'], 0) + 1

    return {
        "pagination": {
            "limit": len(validated_employees),
            "offset": 0,
            "count": len(validated_employees),
            "total": len(validated_employees)
        },
        "metadata": {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "data_quality_version": "2.0",
            "quality_score": round(quality_score, 3),
            "validation_errors": validation_errors,
            "validation_warnings": validation_warnings,
            "role_breakdown": role_breakdown,
            "status_breakdown": status_breakdown,
            "avg_experience_years": round(
                sum(e['experience_years'] for e in validated_employees) /
                len(validated_employees), 1
            ) if validated_employees else 0
        },
        "data": validated_employees
    }


if __name__ == "__main__":
    bucket_name = os.getenv("BUCKET_NAME", "aviation-data")
    airlines_prefix = "raw/airlines/"
    employees_prefix = "raw/employees/"

    minio_client = boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.getenv("MINIO_ACCESS_KEY", "minio_user"),
        aws_secret_access_key=os.getenv("MINIO_SECRET_KEY", "minio_password")
    )

    try:
        airlines = load_json_from_minio(minio_client, bucket_name, airlines_prefix)
        if not airlines:
            raise ValueError("Airlines data not found")

        employees_data = generate_employees_data(airlines, num_per_airline=40)
        timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%d_%H-%M-%S")
        file_name = f"{employees_prefix}employees_{timestamp}.json"

        minio_client.put_object(
            Bucket=bucket_name,
            Key=file_name,
            Body=json.dumps(employees_data, indent=2).encode("utf-8")
        )

        logging.info(f"Employees saved to s3a://{bucket_name}/{file_name}")
        logging.info(f"Quality Score: {employees_data['metadata']['quality_score']}")
        logging.info(f"Generated {employees_data['pagination']['count']} validated employees")
        logging.info(f"Avg Experience: {employees_data['metadata']['avg_experience_years']} years")

    except Exception as e:
        logging.error(f"Error generating employees: {e}")
        exit(1)
