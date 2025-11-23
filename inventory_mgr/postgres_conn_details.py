import os
import sys

postgres_properties = {
    "url": f"jdbc:postgresql://{os.getenv('POSTGRES_HOST', 'localhost')}:5432/{os.getenv('POSTGRES_DB', 'inventory')}",
    "user": os.getenv("POSTGRES_USER", "postgres"),
    "password": os.getenv("POSTGRES_PASSWORD", "postgres"),
    "driver": "org.postgresql.Driver",
    "dbtable": os.getenv("POSTGRES_DB", "inventory"),
    "host": os.getenv("POSTGRES_HOST", "localhost")
}

# Warn if using default password in production
if postgres_properties["host"] != "localhost" and postgres_properties["password"] == "postgres":
    print("WARNING: Using default password with remote database! Set POSTGRES_PASSWORD environment variable.", file=sys.stderr)