
import os

from pathlib import Path
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL
from prefect import flow, task, get_run_logger


# ==========================================
# 1. KONFIGURACJA I POŁĄCZENIE
# ==========================================

BASE_DIR = Path(__file__).resolve().parent.parent

load_dotenv(BASE_DIR / ".env")


def get_engine():

    connection_url = URL.create(
        "mssql+pyodbc",
        host=os.environ["DB_SERVER"],
        database=os.environ["DB_DATABASE"],
        query={
            "driver": os.environ["DB_DRIVER"],
            "Trusted_Connection": "yes",
            "TrustServerCertificate": "yes"
        }
    )

    return create_engine(
        connection_url,
        pool_pre_ping=True
    )


engine = get_engine()


# ==========================================
# 2. BLOKADA PIPELINE'U
# ==========================================

def acquire_lock(conn):

    lock_result = conn.execute(text("""
        SET NOCOUNT ON;

        DECLARE @result int;

        EXEC @result = sp_getapplock
            @Resource = 'NFZ_RDS_TO_DW',
            @LockMode = 'Exclusive',
            @LockOwner = 'Transaction',
            @LockTimeout = 60000;

        SELECT @result;
    """)).scalar_one()

    if lock_result < 0:
        raise RuntimeError(
            "Nie udało się uzyskać blokady DW/ADS"
        )


# ==========================================
# 3. KONTROLA AKTUALNYCH SNAPSHOTÓW
# ==========================================

def validate_snapshots(conn):

    snapshot_count = conn.execute(text("""
        SELECT COUNT(*)
        FROM dw.dim_load_snapshot
        WHERE current_flag = 1
          AND load_status = 'SUCCESS';
    """)).scalar_one()

    voivodeship_count = conn.execute(text("""
        SELECT COUNT(DISTINCT voivodeship_key)
        FROM dw.dim_load_snapshot
        WHERE current_flag = 1
          AND load_status = 'SUCCESS';
    """)).scalar_one()

    if snapshot_count != 16 or voivodeship_count != 16:

        raise ValueError(
            f"Oczekiwano 16 aktualnych snapshotów "
            f"dla 16 województw. "
            f"Otrzymano {snapshot_count} snapshotów "
            f"i {voivodeship_count} województw."
        )

    return snapshot_count


# ==========================================
# 4. LICZBA REKORDÓW ŹRÓDŁOWYCH
# ==========================================

def count_source_rows(conn):

    rows = conn.execute(text("""
        SELECT COUNT(*)
        FROM dw.fact_waiting_list_snapshot f

        INNER JOIN dw.dim_load_snapshot s
            ON s.snapshot_key = f.snapshot_key

        WHERE s.current_flag = 1
          AND s.load_status = 'SUCCESS';
    """)).scalar_one()

    if rows == 0:
        raise ValueError(
            "Brak aktualnych danych w DW"
        )

    return rows


# ==========================================
# 5. PRZYGOTOWANIE DANYCH ADS
# ==========================================

def prepare_ads_source(conn):

    conn.exec_driver_sql("""
        SELECT
            f.snapshot_key,
            f.provider_key,
            f.benefit_key,
            f.case_key,
            f.voivodeship_key,
            l.location_key,

            v.voivodeship_name,
            b.healthcare_benefits_code,
            b.benefits_name,
            c.case_name,

            p.provider_code,
            p.provider_name,

            pu.internal_provider_code,
            pu.internal_provider_name,

            CONCAT(
                p.provider_name,
                N' - ',
                pu.internal_provider_name
            ) AS provider_display_name,

            f.provider_unit_key,

            pu.city,
            pu.district,
            pu.street,
            pu.houseno,
            pu.flatno,
            pu.tel_number,

            s.snapshot_date,
            s.file_date,
            d.full_date AS info_date,

            f.no_of_ppl_waiting,
            f.no_of_ppl_checked,
            f.avg_waiting_time,

            CAST(NULL AS int)
                AS days_to_first_available,

            f.is_available,

            l.latitude,
            l.longitude,

            CASE
                WHEN f.avg_waiting_time IS NULL
                    THEN N'Brak danych'

                WHEN f.avg_waiting_time = 0
                    THEN N'0 dni'

                WHEN f.avg_waiting_time <= 7
                    THEN N'1-7 dni'

                WHEN f.avg_waiting_time <= 30
                    THEN N'8-30 dni'

                WHEN f.avg_waiting_time <= 90
                    THEN N'31-90 dni'

                WHEN f.avg_waiting_time <= 180
                    THEN N'91-180 dni'

                ELSE N'181+ dni'

            END AS wait_bucket

        INTO #ads_source

        FROM dw.fact_waiting_list_snapshot f

        INNER JOIN dw.dim_load_snapshot s
            ON s.snapshot_key = f.snapshot_key
            AND s.voivodeship_key = f.voivodeship_key

        INNER JOIN dw.dim_voivodeship v
            ON v.voivodeship_key = f.voivodeship_key

        INNER JOIN dw.dim_benefit b
            ON b.benefit_key = f.benefit_key

        INNER JOIN dw.dim_case c
            ON c.case_key = f.case_key

        INNER JOIN dw.dim_provider p
            ON p.provider_key = f.provider_key
            AND p.voivodeship_key = f.voivodeship_key

        INNER JOIN dw.dim_provider_unit pu
            ON pu.provider_unit_key = f.provider_unit_key
            AND pu.provider_key = f.provider_key

        INNER JOIN dw.dim_date d
            ON d.date_key = f.info_date_key

        LEFT JOIN dw.dim_location l
            ON l.voivodeship_key = f.voivodeship_key
            AND l.city = pu.city
            AND (
                l.district = pu.district
                OR (
                    l.district IS NULL
                    AND pu.district IS NULL
                )
            )

        WHERE s.current_flag = 1
          AND s.load_status = 'SUCCESS';
    """)


# ==========================================
# 6. WALIDACJA DANYCH PRZED ŁADOWANIEM
# ==========================================

def validate_ads_source(conn, expected_rows):

    actual_rows = conn.execute(text("""
        SELECT COUNT(*)
        FROM #ads_source;
    """)).scalar_one()

    if actual_rows != expected_rows:

        raise ValueError(
            f"Niezgodność liczby rekordów po JOIN: "
            f"DW={expected_rows}, "
            f"ADS_SOURCE={actual_rows}"
        )

    # Kontrola ziarna tabeli ADS

    duplicates = conn.execute(text("""
        SELECT COUNT(*)
        FROM (
            SELECT
                snapshot_key,
                benefit_key,
                provider_unit_key,
                case_key
            FROM #ads_source
            GROUP BY
                snapshot_key,
                benefit_key,
                provider_unit_key,
                case_key
            HAVING COUNT(*) > 1
        ) x;
    """)).scalar_one()

    if duplicates > 0:

        raise ValueError(
            f"Wykryto {duplicates} grup "
            f"duplikatów biznesowych w ADS"
        )

    # Kontrola wymaganych dat

    invalid_dates = conn.execute(text("""
        SELECT COUNT(*)
        FROM #ads_source
        WHERE snapshot_date IS NULL
           OR info_date IS NULL;
    """)).scalar_one()

    if invalid_dates > 0:

        raise ValueError(
            f"Brak wymaganych dat "
            f"w {invalid_dates} rekordach"
        )

    return actual_rows


# ==========================================
# 7. CZYSZCZENIE TABELI ADS
# ==========================================

def clear_ads(conn):

    conn.execute(text("""
        DELETE FROM ads.current_waiting_list;
    """))


# ==========================================
# 8. ŁADOWANIE AKTUALNYCH DANYCH
# ==========================================

def load_ads(conn):

    conn.execute(text("""
        INSERT INTO ads.current_waiting_list (
            snapshot_key,
            provider_key,
            benefit_key,
            case_key,
            voivodeship_key,
            location_key,

            voivodeship_name,
            healthcare_benefits_code,
            benefits_name,
            case_name,

            provider_code,
            provider_name,
            internal_provider_code,
            internal_provider_name,
            provider_display_name,
            provider_unit_key,

            city,
            district,
            street,
            houseno,
            flatno,
            tel_number,

            snapshot_date,
            file_date,
            info_date,

            no_of_ppl_waiting,
            no_of_ppl_checked,
            avg_waiting_time,
            days_to_first_available,
            is_available,

            latitude,
            longitude,
            wait_bucket
        )

        SELECT
            snapshot_key,
            provider_key,
            benefit_key,
            case_key,
            voivodeship_key,
            location_key,

            voivodeship_name,
            healthcare_benefits_code,
            benefits_name,
            case_name,

            provider_code,
            provider_name,
            internal_provider_code,
            internal_provider_name,
            provider_display_name,
            provider_unit_key,

            city,
            district,
            street,
            houseno,
            flatno,
            tel_number,

            snapshot_date,
            file_date,
            info_date,

            no_of_ppl_waiting,
            no_of_ppl_checked,
            avg_waiting_time,
            days_to_first_available,
            is_available,

            latitude,
            longitude,
            wait_bucket

        FROM #ads_source;
    """))


# ==========================================
# 9. WALIDACJA KOŃCOWA
# ==========================================

def validate_ads(conn, expected_rows):

    actual_rows = conn.execute(text("""
        SELECT COUNT(*)
        FROM ads.current_waiting_list;
    """)).scalar_one()

    if actual_rows != expected_rows:

        raise ValueError(
            f"Niezgodność liczby rekordów: "
            f"DW={expected_rows}, ADS={actual_rows}"
        )

    voivodeships = conn.execute(text("""
        SELECT COUNT(DISTINCT voivodeship_key)
        FROM ads.current_waiting_list;
    """)).scalar_one()

    if voivodeships != 16:

        raise ValueError(
            f"ADS zawiera tylko "
            f"{voivodeships} województw"
        )

    return actual_rows


# ==========================================
# 10. GŁÓWNY TASK ŁADOWANIA ADS
# ==========================================

@task(
    name="Refresh ADS current waiting list",
    persist_result=False
)
def refresh_ads():

    logger = get_run_logger()

    logger.info(
        "Rozpoczynam odświeżanie warstwy ADS"
    )

    with engine.begin() as conn:

        acquire_lock(conn)

        snapshots = validate_snapshots(conn)

        logger.info(
            f"Aktualne snapshoty: {snapshots}"
        )

        expected_rows = count_source_rows(conn)

        logger.info(
            f"Rekordy źródłowe DW: {expected_rows}"
        )

        prepare_ads_source(conn)

        logger.info(
            "Przygotowanie danych ADS OK"
        )

        validate_ads_source(
            conn,
            expected_rows
        )

        logger.info(
            "Walidacja danych źródłowych OK"
        )

        clear_ads(conn)

        logger.info(
            "Usunięto poprzednią zawartość ADS"
        )

        load_ads(conn)

        logger.info(
            "Załadowano aktualne dane ADS"
        )

        actual_rows = validate_ads(
            conn,
            expected_rows
        )

        conn.exec_driver_sql("""
            DROP TABLE #ads_source;
        """)

    logger.info(
        f"SUCCESS: ADS zawiera "
        f"{actual_rows} rekordów"
    )

    return actual_rows


# ==========================================
# 11. PIPELINE PREFECT
# ==========================================

@flow(name="NFZ DW to ADS")
def dw_to_ads_pipeline():

    logger = get_run_logger()

    try:

        rows = refresh_ads()

        logger.info(
            f"Podsumowanie: SUCCESS, ROWS={rows}"
        )

    except Exception as error:

        logger.error(
            f"ADS FAILED: "
            f"{getattr(error, 'orig', error)}"
        )

        raise


# ==========================================
# 12. URUCHOMIENIE
# ==========================================

if __name__ == "__main__":

    dw_to_ads_pipeline()
