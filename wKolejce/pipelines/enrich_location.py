
import os
import re
import unicodedata

from pathlib import Path
from collections import defaultdict

import pandas as pd

from dotenv import load_dotenv
from prefect import flow, task, get_run_logger

from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL


# ==========================================
# 1. KONFIGURACJA
# ==========================================

BASE_DIR = Path(__file__).resolve().parent.parent

load_dotenv(BASE_DIR / ".env")

DB_SERVER = os.getenv("DB_SERVER")
DB_DATABASE = os.getenv("DB_DATABASE")
DB_DRIVER = os.getenv(
    "DB_DRIVER",
    "ODBC Driver 17 for SQL Server"
)

LOCATION_FILE = BASE_DIR / "data" / "lokalizacje.csv"

UNMATCHED_FILE = (
    BASE_DIR / "data" / "unmatched_locations.csv"
)


# ==========================================
# 2. POŁĄCZENIE Z SQL SERVER
# ==========================================

def get_engine():

    if not DB_SERVER or not DB_DATABASE:
        raise RuntimeError(
            "Brak konfiguracji bazy danych w .env"
        )

    connection_string = (
        f"DRIVER={{{DB_DRIVER}}};"
        f"SERVER={DB_SERVER};"
        f"DATABASE={DB_DATABASE};"
        "Trusted_Connection=yes;"
        "TrustServerCertificate=yes;"
    )

    connection_url = URL.create(
        "mssql+pyodbc",
        query={"odbc_connect": connection_string}
    )

    return create_engine(
        connection_url,
        pool_pre_ping=True
    )


# ==========================================
# 3. NORMALIZACJA NAZW
# ==========================================

def normalize(value):

    if value is None or pd.isna(value):
        return ""

    value = str(value).strip().upper()

    value = value.replace("Ł", "L")

    value = unicodedata.normalize("NFD", value)

    value = "".join(
        char for char in value
        if not unicodedata.combining(char)
    )

    value = re.sub(r"\s+", " ", value)

    return value


# ==========================================
# 4. POBRANIE LOKALIZACJI Z DW
# ==========================================

@task
def extract_locations():

    logger = get_run_logger()

    engine = get_engine()

    query = text("""
        SELECT DISTINCT
            u.city,
            u.district,
            p.voivodeship_key,
            v.voivodeship_name

        FROM dw.dim_provider_unit u

        INNER JOIN dw.dim_provider p
            ON u.provider_key = p.provider_key

        INNER JOIN dw.dim_voivodeship v
            ON p.voivodeship_key = v.voivodeship_key

        WHERE u.city IS NOT NULL

            AND LTRIM(RTRIM(u.city)) <> ''

            AND NOT EXISTS (
                SELECT 1

                FROM dw.dim_location l

                WHERE l.city = u.city

                    AND (
                        l.district = u.district
                        OR (
                            l.district IS NULL
                            AND u.district IS NULL
                        )
                    )

                    AND l.voivodeship_key =
                        p.voivodeship_key

                    AND l.latitude IS NOT NULL
                    AND l.longitude IS NOT NULL
            );
    """)

    try:

        with engine.connect() as conn:

            df = pd.read_sql(query, conn)

    finally:

        engine.dispose()

    logger.info(
        f"Lokalizacje do uzupełnienia: {len(df)}"
    )

    return df


# ==========================================
# 5. WCZYTANIE DANYCH REFERENCYJNYCH
# ==========================================

@task
def load_reference_locations():

    logger = get_run_logger()

    if not LOCATION_FILE.exists():

        raise FileNotFoundError(
            f"Brak pliku: {LOCATION_FILE}"
        )

    df = pd.read_csv(
        LOCATION_FILE,
        sep=";",
        encoding="utf-8-sig",
        dtype=str,
        keep_default_na=False
    )

    required_columns = {
        "city",
        "district",
        "voivodeship",
        "latitude",
        "longitude"
    }

    missing = required_columns - set(df.columns)

    if missing:

        raise ValueError(
            f"Brak wymaganych kolumn: {missing}"
        )

    for column in ["latitude", "longitude"]:

        df[column] = pd.to_numeric(
            df[column].str.replace(",", ".", regex=False),
            errors="coerce"
        )

    # Odrzucenie pustych i nieprawidłowych współrzędnych.
    # Zakres obejmujący obszar Polski.

    df = df[
        df["latitude"].between(49, 55)
        & df["longitude"].between(14, 25)
        & df["city"].str.strip().ne("")
        & df["voivodeship"].str.strip().ne("")
    ].copy()

    if df.empty:

        raise ValueError(
            "Plik nie zawiera poprawnych lokalizacji."
        )

    logger.info(
        f"Wczytano lokalizacji referencyjnych: {len(df)}"
    )

    return df


# ==========================================
# 6. DOPASOWANIE WSPÓŁRZĘDNYCH
# ==========================================

@task
def match_locations(locations, reference):

    logger = get_run_logger()

    lookup = defaultdict(set)

    for row in reference.itertuples(index=False):

        key = (
            normalize(row.city),
            normalize(row.district),
            normalize(row.voivodeship)
        )

        lookup[key].add(
            (
                float(row.latitude),
                float(row.longitude)
            )
        )

    matched = []
    unmatched = []

    for row in locations.itertuples(index=False):

        city = normalize(row.city)
        district = normalize(row.district)
        voivodeship = normalize(row.voivodeship_name)

        key = (
            city,
            district,
            voivodeship
        )

        candidates = lookup.get(key, set())

        # Obsługa nazw takich jak KRAKÓW-PODGÓRZE.
        # Dopasowanie tylko wtedy, gdy istnieje
        # odpowiednia para miasto + dzielnica.

        if not candidates and "-" in city:

            city_parts = city.split("-", 1)

            alternative_key = (
                city_parts[0].strip(),
                city_parts[1].strip(),
                voivodeship
            )

            candidates = lookup.get(
                alternative_key,
                set()
            )

        record = {
            "city": str(row.city),
            "district": (
                None
                if pd.isna(row.district)
                else str(row.district)
            ),
            "voivodeship_key": int(
                row.voivodeship_key
            )
        }

        # Nie wybieramy losowo współrzędnych,
        # jeżeli nazwa jest niejednoznaczna.

        if len(candidates) != 1:

            unmatched.append({
                **record,
                "voivodeship": row.voivodeship_name,
                "reason": (
                    "AMBIGUOUS"
                    if len(candidates) > 1
                    else "NOT_FOUND"
                )
            })

            continue

        latitude, longitude = next(iter(candidates))

        matched.append({
            **record,
            "latitude": latitude,
            "longitude": longitude
        })

    logger.info(
        f"Dopasowane lokalizacje: {len(matched)}"
    )

    logger.info(
        f"Niedopasowane lokalizacje: {len(unmatched)}"
    )

    pd.DataFrame(
        unmatched,
        columns=[
            "city",
            "district",
            "voivodeship_key",
            "voivodeship",
            "reason"
        ]
    ).to_csv(
        UNMATCHED_FILE,
        sep=";",
        index=False,
        encoding="utf-8-sig"
    )

    return matched


# ==========================================
# 7. ZASILENIE DW.DIM_LOCATION
# ==========================================

@task
def load_dim_location(records):

    logger = get_run_logger()

    if not records:

        logger.warning(
            "Brak lokalizacji do zapisania."
        )

        return

    engine = get_engine()

    update_query = text("""
        UPDATE dw.dim_location

        SET
            latitude = :latitude,
            longitude = :longitude

        WHERE city = :city

            AND (
                district = :district
                OR (
                    district IS NULL
                    AND :district IS NULL
                )
            )

            AND voivodeship_key = :voivodeship_key

            AND (
                latitude IS NULL
                OR longitude IS NULL
            );
    """)

    insert_query = text("""
        INSERT INTO dw.dim_location (
            city,
            district,
            voivodeship_key,
            latitude,
            longitude
        )

        SELECT
            :city,
            :district,
            :voivodeship_key,
            :latitude,
            :longitude

        WHERE NOT EXISTS (

            SELECT 1

            FROM dw.dim_location
                WITH (UPDLOCK, HOLDLOCK)

            WHERE city = :city

                AND (
                    district = :district
                    OR (
                        district IS NULL
                        AND :district IS NULL
                    )
                )

                AND voivodeship_key =
                    :voivodeship_key
        );
    """)

    try:

        with engine.begin() as conn:

            conn.execute(
                update_query,
                records
            )

            conn.execute(
                insert_query,
                records
            )

    finally:

        engine.dispose()

    logger.info(
        f"Przetworzono {len(records)} lokalizacji."
    )


# ==========================================
# 8. WALIDACJA
# ==========================================

@task
def validate_locations():

    logger = get_run_logger()

    engine = get_engine()

    query = text("""
        SELECT
            COUNT(*) AS total_locations,

            COUNT(
                CASE
                    WHEN latitude IS NOT NULL
                     AND longitude IS NOT NULL
                    THEN 1
                END
            ) AS locations_with_coordinates

        FROM dw.dim_location;
    """)

    try:

        with engine.connect() as conn:

            result = conn.execute(query).mappings().one()

            logger.info(
                f"Wszystkie lokalizacje: "
                f"{result['total_locations']}"
            )

            logger.info(
                f"Lokalizacje ze współrzędnymi: "
                f"{result['locations_with_coordinates']}"
            )

    finally:

        engine.dispose()


# ==========================================
# 9. GŁÓWNY FLOW
# ==========================================

@flow(
    name="Enrich DW Location",
    log_prints=True
)
def enrich_location_pipeline():

    logger = get_run_logger()

    logger.info(
        "START - uzupełnianie danych geograficznych"
    )

    locations = extract_locations()

    if not locations.empty:

        reference = load_reference_locations()

        matched = match_locations(
            locations,
            reference
        )

        load_dim_location(matched)

    else:

        logger.info(
            "Brak nowych lokalizacji do uzupełnienia."
        )

    validate_locations()

    logger.info(
        "END - uzupełnianie danych geograficznych"
    )


# ==========================================
# 10. URUCHOMIENIE
# ==========================================

if __name__ == "__main__":

    enrich_location_pipeline()
