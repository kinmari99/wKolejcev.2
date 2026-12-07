
import os

from pathlib import Path
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL
from prefect import flow, task, get_run_logger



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



@task(name="Get unprocessed RDS batches", persist_result=False)
def get_new_batches():

    with engine.connect() as conn:

        result = conn.execute(text("""
            SELECT b.load_batch_id
            FROM rds.load_batch b
            WHERE b.status = 'SUCCESS'
              AND EXISTS (
                  SELECT 1
                  FROM rds.nfz_raw_wait_times r
                  WHERE r.load_batch_id = b.load_batch_id
                    AND NOT EXISTS (
                        SELECT 1
                        FROM dw.fact_waiting_list_snapshot f
                        WHERE f.source_raw_id = r.raw_id
                    )
              )
            ORDER BY b.load_batch_id;
        """))

        return result.scalars().all()



def prepare_source(conn, batch_id):

    batch_id = int(batch_id)

    conn.exec_driver_sql(f"""
        SELECT
            r.*,
            COALESCE(
                CAST(r.info_date AS date),
                DATEFROMPARTS(
                    r.[year],
                    CONVERT(int, r.[month]),
                    1
                )
            ) AS report_date
        INTO #source
        FROM rds.nfz_raw_wait_times r
        INNER JOIN rds.load_batch b
            ON b.load_batch_id = r.load_batch_id
        WHERE r.load_batch_id = {batch_id}
          AND b.status = 'SUCCESS';
    """)


    actual_rows = conn.execute(text("""
        SELECT COUNT(*) FROM #source;
    """)).scalar_one()

    expected_rows = conn.execute(
        text("""
            SELECT rows_loaded
            FROM rds.load_batch
            WHERE load_batch_id = :batch_id
              AND status = 'SUCCESS';
        """),
        {"batch_id": batch_id}
    ).scalar_one()

    if actual_rows == 0:
        raise ValueError("Brak danych źródłowych")

    if actual_rows != expected_rows:
        raise ValueError(
            f"Niezgodność RDS: "
            f"{actual_rows} != {expected_rows}"
        )


    invalid_units = conn.execute(text("""
        SELECT COUNT(*)
        FROM #source
        WHERE internal_provider_code IS NULL
           OR LTRIM(RTRIM(internal_provider_code)) = ''
           OR city IS NULL
           OR LTRIM(RTRIM(city)) = '';
    """)).scalar_one()

    if invalid_units > 0:
        raise ValueError(
            f"Brak kodu komórki lub miasta "
            f"w {invalid_units} rekordach"
        )


    conflicts = conn.execute(text("""
        SELECT COUNT(*)
        FROM (
            SELECT nfz_code
            FROM #source
            GROUP BY nfz_code
            HAVING COUNT(DISTINCT voivodeship) > 1

            UNION ALL

            SELECT voivodeship
            FROM #source
            GROUP BY voivodeship
            HAVING COUNT(DISTINCT nfz_code) > 1
        ) x;
    """)).scalar_one()

    if conflicts > 0:
        raise ValueError(
            "Niejednoznaczne mapowanie województw"
        )

    return actual_rows



def load_dim_voivodeship(conn):

    conn.execute(text("""
        INSERT INTO dw.dim_voivodeship (
            voivodeship_name,
            nfz_code
        )
        SELECT DISTINCT
            s.voivodeship,
            s.nfz_code
        FROM #source s
        WHERE NOT EXISTS (
            SELECT 1
            FROM dw.dim_voivodeship d
            WHERE d.nfz_code = s.nfz_code
        );
    """))



def load_dim_benefit(conn):


    conn.execute(text("""
        SELECT
            healthcare_benefits_code,
            benefits_name
        INTO #benefit
        FROM (
            SELECT
                healthcare_benefits_code,
                benefits_name,
                ROW_NUMBER() OVER (
                    PARTITION BY healthcare_benefits_code
                    ORDER BY raw_id DESC
                ) AS rn
            FROM #source
        ) x
        WHERE rn = 1;
    """))


    conn.execute(text("""
        UPDATE d
        SET d.benefits_name = s.benefits_name,
            d.is_active = 1
        FROM dw.dim_benefit d
        INNER JOIN #benefit s
            ON s.healthcare_benefits_code =
               d.healthcare_benefits_code;
    """))


    conn.execute(text("""
        INSERT INTO dw.dim_benefit (
            healthcare_benefits_code,
            benefits_name,
            is_active
        )
        SELECT
            s.healthcare_benefits_code,
            s.benefits_name,
            1
        FROM #benefit s
        WHERE NOT EXISTS (
            SELECT 1
            FROM dw.dim_benefit d
            WHERE d.healthcare_benefits_code =
                  s.healthcare_benefits_code
        );
    """))


def load_dim_case(conn):

    conn.execute(text("""
        INSERT INTO dw.dim_case (case_name)
        SELECT s.case_name
        FROM (
            VALUES
                (N'PRZYPADEK PILNY'),
                (N'PRZYPADEK STABILNY')
        ) s(case_name)
        WHERE NOT EXISTS (
            SELECT 1
            FROM dw.dim_case d
            WHERE d.case_name = s.case_name
        );
    """))


def load_dim_date(conn):

    conn.execute(text("""
        SET DATEFIRST 1;

        INSERT INTO dw.dim_date (
            date_key,
            full_date,
            day_number,
            month_number,
            month_name,
            quarter_number,
            year_number,
            day_of_week,
            is_weekend
        )
        SELECT DISTINCT
            CONVERT(
                int,
                CONVERT(char(8), s.report_date, 112)
            ),
            s.report_date,
            DAY(s.report_date),
            MONTH(s.report_date),
            CHOOSE(
                MONTH(s.report_date),
                N'Styczeń',
                N'Luty',
                N'Marzec',
                N'Kwiecień',
                N'Maj',
                N'Czerwiec',
                N'Lipiec',
                N'Sierpień',
                N'Wrzesień',
                N'Październik',
                N'Listopad',
                N'Grudzień'
            ),
            DATEPART(quarter, s.report_date),
            YEAR(s.report_date),
            DATEPART(weekday, s.report_date),
            CASE
                WHEN DATEPART(
                    weekday, s.report_date
                ) IN (6, 7)
                THEN 1
                ELSE 0
            END
        FROM #source s
        WHERE NOT EXISTS (
            SELECT 1
            FROM dw.dim_date d
            WHERE d.full_date = s.report_date
        );
    """))



def load_dim_provider(conn):

    conn.execute(text("""
        SELECT
            x.provider_code,
            x.provider_name,
            v.voivodeship_key
        INTO #provider
        FROM (
            SELECT
                provider_code,
                provider_name,
                nfz_code,
                ROW_NUMBER() OVER (
                    PARTITION BY provider_code, nfz_code
                    ORDER BY raw_id DESC
                ) AS rn
            FROM #source
        ) x
        INNER JOIN dw.dim_voivodeship v
            ON v.nfz_code = x.nfz_code
        WHERE x.rn = 1;
    """))

    conn.execute(text("""
        UPDATE d
        SET d.provider_name = s.provider_name,
            d.is_active = 1
        FROM dw.dim_provider d
        INNER JOIN #provider s
            ON s.provider_code = d.provider_code
            AND s.voivodeship_key = d.voivodeship_key;
    """))


    conn.execute(text("""
        INSERT INTO dw.dim_provider (
            provider_code,
            provider_name,
            voivodeship_key,
            is_active
        )
        SELECT
            s.provider_code,
            s.provider_name,
            s.voivodeship_key,
            1
        FROM #provider s
        WHERE NOT EXISTS (
            SELECT 1
            FROM dw.dim_provider d
            WHERE d.provider_code = s.provider_code
              AND d.voivodeship_key = s.voivodeship_key
        );
    """))


def load_dim_provider_unit(conn):

    conn.execute(text("""
        SELECT
            p.provider_key,
            x.internal_provider_code,
            x.internal_provider_name,
            x.city,
            x.district,
            x.street,
            x.houseno,
            x.flatno,
            x.tel_number
        INTO #provider_unit
        FROM (
            SELECT *,
                ROW_NUMBER() OVER (
                    PARTITION BY
                        nfz_code,
                        provider_code,
                        internal_provider_code
                    ORDER BY raw_id DESC
                ) AS rn
            FROM #source
        ) x

        INNER JOIN dw.dim_voivodeship v
            ON v.nfz_code = x.nfz_code

        INNER JOIN dw.dim_provider p
            ON p.provider_code = x.provider_code
            AND p.voivodeship_key = v.voivodeship_key

        WHERE x.rn = 1;
    """))


    conn.execute(text("""
        UPDATE d
        SET
            d.internal_provider_name =
                s.internal_provider_name,
            d.city = s.city,
            d.district = s.district,
            d.street = s.street,
            d.houseno = s.houseno,
            d.flatno = s.flatno,
            d.tel_number = s.tel_number,
            d.is_active = 1
        FROM dw.dim_provider_unit d
        INNER JOIN #provider_unit s
            ON s.provider_key = d.provider_key
            AND s.internal_provider_code =
                d.internal_provider_code;
    """))


    conn.execute(text("""
        INSERT INTO dw.dim_provider_unit (
            provider_key,
            internal_provider_code,
            internal_provider_name,
            city,
            district,
            street,
            houseno,
            flatno,
            tel_number,
            is_active
        )
        SELECT
            s.provider_key,
            s.internal_provider_code,
            s.internal_provider_name,
            s.city,
            s.district,
            s.street,
            s.houseno,
            s.flatno,
            s.tel_number,
            1
        FROM #provider_unit s
        WHERE NOT EXISTS (
            SELECT 1
            FROM dw.dim_provider_unit d
            WHERE d.provider_key = s.provider_key
              AND d.internal_provider_code =
                  s.internal_provider_code
        );
    """))


def load_dim_snapshot(conn, batch_id):

    batch_id = int(batch_id)

    conn.exec_driver_sql(f"""
        SELECT DISTINCT
            v.voivodeship_key,
            old.snapshot_key AS previous_key
        INTO #new_snapshot
        FROM #source s
        INNER JOIN dw.dim_voivodeship v
            ON v.nfz_code = s.nfz_code
        LEFT JOIN dw.dim_load_snapshot old
            ON old.voivodeship_key =
               v.voivodeship_key
            AND old.current_flag = 1
        WHERE NOT EXISTS (
            SELECT 1
            FROM dw.dim_load_snapshot d
            WHERE d.load_batch_id = {batch_id}
              AND d.voivodeship_key =
                  v.voivodeship_key
        );
    """)


    conn.execute(text("""
        UPDATE d
        SET current_flag = 0
        FROM dw.dim_load_snapshot d
        INNER JOIN #new_snapshot s
            ON s.previous_key = d.snapshot_key;
    """))


    conn.execute(
        text("""
            INSERT INTO dw.dim_load_snapshot (
                load_batch_id,
                file_name,
                file_date,
                voivodeship_key,
                snapshot_date,
                current_flag,
                previous_snapshot_key,
                load_status
            )
            SELECT
                b.load_batch_id,
                b.file_name,
                b.file_date,
                s.voivodeship_key,
                SYSUTCDATETIME(),
                1,
                s.previous_key,
                'SUCCESS'
            FROM #new_snapshot s
            CROSS JOIN rds.load_batch b
            WHERE b.load_batch_id = :batch_id;
        """),
        {"batch_id": batch_id}
    )


def load_fact_waiting_list(conn):

    conn.execute(text("""
        INSERT INTO dw.fact_waiting_list_snapshot (
            snapshot_key,
            voivodeship_key,
            benefit_key,
            provider_key,
            provider_unit_key,
            case_key,
            info_date_key,
            no_of_ppl_waiting,
            no_of_ppl_checked,
            avg_waiting_time,
            source_raw_id,
            is_available
        )
        SELECT
            sn.snapshot_key,
            v.voivodeship_key,
            b.benefit_key,
            p.provider_key,
            pu.provider_unit_key,
            c.case_key,
            d.date_key,
            s.no_of_ppl_waiting,
            s.no_of_ppl_checked,
            s.avg_waiting_time,
            s.raw_id,
            NULL

        FROM #source s

        INNER JOIN dw.dim_voivodeship v
            ON v.nfz_code = s.nfz_code

        INNER JOIN dw.dim_benefit b
            ON b.healthcare_benefits_code =
               s.healthcare_benefits_code

        INNER JOIN dw.dim_provider p
            ON p.provider_code = s.provider_code
            AND p.voivodeship_key =
                v.voivodeship_key

        INNER JOIN dw.dim_provider_unit pu
            ON pu.provider_key = p.provider_key
            AND pu.internal_provider_code =
                s.internal_provider_code

        INNER JOIN dw.dim_case c
            ON c.case_name = s.category

        INNER JOIN dw.dim_date d
            ON d.full_date = s.report_date

        INNER JOIN dw.dim_load_snapshot sn
            ON sn.load_batch_id = s.load_batch_id
            AND sn.voivodeship_key =
                v.voivodeship_key

        WHERE NOT EXISTS (
            SELECT 1
            FROM dw.fact_waiting_list_snapshot f
            WHERE f.source_raw_id = s.raw_id
        );
    """))



def validate_fact(conn, expected_rows):

    actual_rows = conn.execute(text("""
        SELECT COUNT(*)
        FROM dw.fact_waiting_list_snapshot f
        INNER JOIN #source s
            ON s.raw_id = f.source_raw_id;
    """)).scalar_one()

    if actual_rows != expected_rows:

        raise ValueError(
            f"Niezgodność liczby faktów: "
            f"oczekiwano {expected_rows}, "
            f"otrzymano {actual_rows}"
        )

    return actual_rows



@task(name="Load RDS batch into DW", persist_result=False)
def load_batch_to_dw(batch_id):

    logger = get_run_logger()

    logger.info(
        f"Rozpoczynam batch {batch_id}"
    )



    with engine.begin() as conn:

        lock_result = conn.execute(text("""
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
                "Nie udało się uzyskać blokady DW"
            )

        expected_rows = prepare_source(
            conn, batch_id
        )

        logger.info(
            f"Rekordy źródłowe: {expected_rows}"
        )

        load_dim_voivodeship(conn)
        logger.info("dim_voivodeship OK")

        load_dim_benefit(conn)
        logger.info("dim_benefit OK")

        load_dim_case(conn)
        logger.info("dim_case OK")

        load_dim_date(conn)
        logger.info("dim_date OK")

        load_dim_provider(conn)
        logger.info("dim_provider OK")

        load_dim_provider_unit(conn)
        logger.info("dim_provider_unit OK")

        load_dim_snapshot(conn, batch_id)
        logger.info("dim_load_snapshot OK")

        load_fact_waiting_list(conn)
        logger.info("fact_waiting_list_snapshot OK")

        actual_rows = validate_fact(
            conn, expected_rows
        )


        conn.execute(text("""
            DROP TABLE #new_snapshot;
            DROP TABLE #provider_unit;
            DROP TABLE #provider;
            DROP TABLE #benefit;
            DROP TABLE #source;
        """))


    logger.info(
        f"SUCCESS: batch {batch_id}, "
        f"fakty: {actual_rows}"
    )

    return actual_rows


@flow(name="NFZ RDS to Data Warehouse")
def rds_to_dw_pipeline():

    logger = get_run_logger()

    batches = get_new_batches()

    if not batches:
        logger.info(
            "Brak nowych batchy. "
            "DW jest aktualne względem RDS."
        )
        return

    logger.info(
        f"Batchy do przetworzenia: {len(batches)}"
    )

    success = 0
    failed = 0
    total_rows = 0

    for batch_id in batches:

        try:

            rows = load_batch_to_dw(batch_id)

            success += 1
            total_rows += rows

        except Exception as error:

            failed += 1

            logger.error(
                f"Batch {batch_id} FAILED: "
                f"{getattr(error, 'orig', error)}"
            )

    logger.info(
        f"Podsumowanie: "
        f"SUCCESS={success}, "
        f"FAILED={failed}, "
        f"ROWS={total_rows}"
    )

    if failed > 0:

        raise RuntimeError(
            f"Nie udało się przetworzyć "
            f"{failed} batchy"
        )



if __name__ == "__main__":

    rds_to_dw_pipeline()
