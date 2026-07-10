import traceback
import psycopg2
from config import POSTGRES_HOST, POSTGRES_PORT, POSTGRES_DB, POSTGRES_USER, POSTGRES_PASSWORD

def get_db_connection():
    return psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD
    )

def ensure_database_schema():
    ddl_statements = [
        """
        CREATE TABLE IF NOT EXISTS dim_user (
            user_id TEXT PRIMARY KEY,
            email   TEXT
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS dim_device (
            device_id  TEXT PRIMARY KEY,
            user_agent TEXT,
            browser    TEXT,
            os         TEXT
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS dim_product (
            product_id  TEXT PRIMARY KEY,
            option_text JSONB
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS dim_location (
            location_id TEXT PRIMARY KEY,
            ip          TEXT,
            country     TEXT,
            region      TEXT,
            city        TEXT,
            latitude    TEXT,
            longitude   TEXT,
            location    TEXT  
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS dim_store (
            store_id TEXT PRIMARY KEY,
            location TEXT
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS dim_time (
            time_id    TEXT PRIMARY KEY,
            time_stamp BIGINT,
            hour       INT,
            day        INT,
            month      INT,
            year       INT
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS fact_log (
            log_id       TEXT PRIMARY KEY,
            user_id      TEXT,
            device_id    TEXT,
            store_id     TEXT,
            product_id   TEXT,
            time_id      TEXT,
            location_id  TEXT,
            option_id    TEXT,
            api_version  TEXT,
            collection   TEXT,
            current_url  TEXT,
            referrer_url TEXT
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS staging_logs (
            log_id       TEXT,
            batch_id     TEXT,
            user_id      TEXT,
            device_id    TEXT,
            store_id     TEXT,
            product_id   TEXT,
            time_stamp   BIGINT,
            log_hour     INT,
            day          INT,
            month        INT,
            year         INT,
            location_id  TEXT,
            option       TEXT,
            api_version  TEXT,
            collection   TEXT,
            current_url  TEXT,
            referrer_url TEXT,
            email        TEXT,
            user_agent   TEXT,
            browser      TEXT,
            os           TEXT,
            country      TEXT,
            region       TEXT,
            city         TEXT,
            latitude     TEXT,
            longitude    TEXT
        )
        """,
    ]
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            for ddl in ddl_statements:
                cur.execute(ddl)
            cur.execute(
                "INSERT INTO dim_user (user_id, email) "
                "VALUES ('unknown_user', 'unknown@email.com') "
                "ON CONFLICT (user_id) DO NOTHING"
            )
        conn.commit()
        print(">>> Database schema ensured successfully")
    except Exception as e:
        conn.rollback()
        print(f">>> Error ensuring database schema: {e}")
        traceback.print_exc()
        raise
    finally:
        conn.close()

def delete_staging_rows(batch_id):
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM staging_logs WHERE batch_id = %s",
                (str(batch_id),)
            )
        conn.commit()
        print(f">>> Deleted staging rows for batch {batch_id}")
    except Exception as e:
        conn.rollback()
        print(f">>> Error deleting staging rows for batch {batch_id}: {e}")
        traceback.print_exc()
        raise
    finally:
        conn.close()

def merge_staging_to_warehouse(batch_id):
    print(f">>> merge_staging_to_warehouse called with batch_id={batch_id}")
    conn = get_db_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*), COUNT(email), COUNT(device_id), COUNT(product_id) "
                "FROM staging_logs WHERE batch_id = %s",
                (str(batch_id),)
            )
            total, has_email, has_device, has_product = cur.fetchone()
        print(f">>> staging_logs diagnostics for batch {batch_id}:")
        print(f"    total rows       = {total}")
        print(f"    non-null email   = {has_email}")
        print(f"    non-null device  = {has_device}")
        print(f"    non-null product = {has_product}")
        if total == 0:
            print(f">>> WARNING: No rows in staging_logs for batch_id='{batch_id}'. Skipping merge.")
            return

        sql_merges = [
            (
                "dim_user",
                """
                INSERT INTO dim_user (user_id, email)
                SELECT DISTINCT
                    COALESCE(email, 'unknown_user')      AS user_id,
                    COALESCE(email, 'unknown@email.com') AS email
                FROM staging_logs
                WHERE batch_id = %s
                ON CONFLICT (user_id) DO UPDATE SET email = EXCLUDED.email
                """
            ),
            (
                "dim_device",
                """
                INSERT INTO dim_device (device_id, user_agent, browser, os)
                SELECT DISTINCT device_id, user_agent, browser, os
                FROM staging_logs
                WHERE batch_id = %s AND device_id IS NOT NULL
                ON CONFLICT (device_id) DO UPDATE SET
                    user_agent = EXCLUDED.user_agent,
                    browser    = EXCLUDED.browser,
                    os         = EXCLUDED.os
                """
            ),
            (
                "dim_product",
                """
                INSERT INTO dim_product (product_id, option_text)
                SELECT DISTINCT ON (product_id) product_id, option::jsonb
                FROM staging_logs
                WHERE batch_id = %s
                AND product_id IS NOT NULL
                ON CONFLICT (product_id)
                DO UPDATE SET option_text = EXCLUDED.option_text
                """
            ),
            (
                "dim_location",
                """
                INSERT INTO dim_location (
                    location_id, ip, country, region, city, latitude, longitude, location
                )
                SELECT DISTINCT
                    location_id,
                    location_id AS ip,
                    country,
                    region,
                    city,
                    latitude,
                    longitude,
                    CONCAT_WS(', ', country, region, city) AS location
                FROM staging_logs
                WHERE batch_id = %s AND location_id IS NOT NULL
                ON CONFLICT (location_id) DO UPDATE SET
                    ip         = EXCLUDED.ip,
                    country    = EXCLUDED.country,
                    region     = EXCLUDED.region,
                    city       = EXCLUDED.city,
                    latitude   = EXCLUDED.latitude,
                    longitude  = EXCLUDED.longitude,
                    location   = EXCLUDED.location
                """
            ),
            (
                "dim_store",
                """
                INSERT INTO dim_store (store_id, location)
                SELECT DISTINCT store_id, 'unknown' AS location
                FROM staging_logs
                WHERE batch_id = %s AND store_id IS NOT NULL
                ON CONFLICT (store_id) DO NOTHING
                """
            ),
            (
                "dim_time",
                """
                INSERT INTO dim_time (time_id, time_stamp, hour, day, month, year)
                SELECT DISTINCT
                    log_id       AS time_id,
                    time_stamp,
                    log_hour     AS hour,
                    day, month, year
                FROM staging_logs
                WHERE batch_id = %s
                    AND log_id     IS NOT NULL
                    AND time_stamp IS NOT NULL
                ON CONFLICT (time_id) DO UPDATE SET
                    time_stamp = EXCLUDED.time_stamp,
                    hour       = EXCLUDED.hour,
                    day        = EXCLUDED.day,
                    month      = EXCLUDED.month,
                    year       = EXCLUDED.year
                """
            ),
            (
                "fact_log",
                """
                INSERT INTO fact_log (
                    log_id, user_id, device_id, store_id, product_id,
                    time_id, location_id, option_id,
                    api_version, collection, current_url, referrer_url
                )
                SELECT DISTINCT
                    log_id,
                    COALESCE(email, 'unknown_user') AS user_id,
                    device_id,
                    store_id,
                    product_id,
                    log_id AS time_id,
                    location_id,
                    NULL   AS option_id,
                    api_version,
                    collection,
                    current_url,
                    referrer_url
                FROM staging_logs
                WHERE batch_id = %s AND log_id IS NOT NULL
                ON CONFLICT (log_id) DO NOTHING
                """
            ),
        ]
        with conn.cursor() as cur:
            for table_name, query in sql_merges:
                print(f">>> Executing INSERT into {table_name}...")
                cur.execute(query, (str(batch_id),))
                print(f">>> {table_name}: {cur.rowcount} rows inserted/updated")
        conn.commit()
        print(f">>> Successfully merged batch {batch_id} into all warehouse tables")
        delete_staging_rows(batch_id)
    except Exception as e:
        conn.rollback()
        print(f">>> ERROR merging staging to DWH for batch {batch_id}: {e}")
        traceback.print_exc()
        raise
    finally:
        conn.close()