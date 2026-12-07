
import os
import hashlib
import re
import json

import pandas as pd

from pathlib import Path
from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL
from prefect import flow, task, get_run_logger



BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "dane"    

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
        fast_executemany=True,
        pool_pre_ping=True
    )


engine = get_engine()



@task(name="Discover Excel files")
def discover_files():

    files = sorted(
        file for file in DATA_DIR.glob("*.xlsx")
        if not file.name.startswith("~$")
    )

    if not files:
        raise FileNotFoundError(
            f"Brak plików Excel w {DATA_DIR}"
        )

    return files



@task(name="Calculate file hash")
def calculate_hash(file_path):

    sha256 = hashlib.sha256()

    with open(file_path, "rb") as file:

        for chunk in iter(
            lambda: file.read(65536), b""
        ):
            sha256.update(chunk)

    return sha256.hexdigest()



@task(name="Register load batch")
def register_batch(file_path, file_hash):

    logger = get_run_logger()

    with engine.begin() as conn:

        existing_batch = conn.execute(
            text("""
                SELECT load_batch_id, status
                FROM rds.load_batch
                    WITH (UPDLOCK, HOLDLOCK)
                WHERE file_hash = :file_hash
                AND status IN ('STARTED', 'SUCCESS')
            """),
            {"file_hash": file_hash}
        ).mappings().first()

        if existing_batch is not None:

            logger.info(
                f"Pomijam {file_path.name}. "
                f"Status: {existing_batch['status']}"
            )

            return None

        result = conn.execute(
            text("""
                INSERT INTO rds.load_batch
                (
                    source_system,
                    file_name,
                    file_url,
                    file_hash,
                    file_date,
                    status,
                    rows_raw,
                    rows_loaded
                )
                OUTPUT INSERTED.load_batch_id
                VALUES
                (
                    'NFZ_TERMINY_LECZENIA',
                    :file_name,
                    :file_url,
                    :file_hash,
                    NULL,
                    'STARTED',
                    0,
                    0
                )
            """),
            {
                "file_name": file_path.name,
                "file_url": file_path.resolve().as_uri(),
                "file_hash": file_hash
            }
        )

        batch_id = result.scalar_one()

    logger.info(f"Utworzono batch: {batch_id}")

    return batch_id



@task(name="Extract Excel data")
def extract_excel(file_path):

    df = pd.read_excel(
        file_path,
        sheet_name="Dane",
        header=2,
        dtype=str,
        engine="openpyxl",
        keep_default_na=False
    )

    df["source_row_num"] = df.index + 4

    source_columns = [
        col for col in df.columns
        if col != "source_row_num"
    ]

    df = df.loc[
        df[source_columns]
        .apply(lambda col: col.str.strip())
        .ne("")
        .any(axis=1)
    ].copy()

    return df



def parse_address(address):

    parts = str(address).split(";")

    city = parts[0].strip() if parts else None

    street_full = (
        parts[1].strip()
        if len(parts) > 1
        else None
    )

    phone = (
        ";".join(parts[2:]).strip()
        if len(parts) > 2
        else None
    )

    street = street_full
    houseno = None
    flatno = None

    if street_full:

        match = re.match(
            r"^(.*?)\s+(\d+[A-Za-z]?)"
            r"(?:/(\d+[A-Za-z]?))?$",
            street_full
        )

        if match:
            street = match.group(1)
            houseno = match.group(2)
            flatno = match.group(3)

    return {
        "city": city or None,
        "district": None,
        "street": street or None,
        "houseno": houseno,
        "flatno": flatno,
        "tel_number": phone or None
    }




@task(name="Transform data")
def transform_data(df, batch_id, file_name):

    df = df.copy()

    df.columns = df.columns.str.strip()

    column_mapping = {
        "Rok": "year",
        "Miesiąc": "month",
        "Kod OW NFZ": "nfz_code",
        "Nazwa województwa": "voivodeship",
        "Kod świadczenia": "healthcare_benefits_code",
        "Nazwa świadczenia": "benefits_name",
        "Kategoria medyczna": "category",
        "Kod świadczeniodawcy": "provider_code",
        "Nazwa świadczeniodawcy": "provider_name",
        "Kod techniczny komórki": "internal_provider_code",
        "Nazwa komórki": "internal_provider_name",
        "Adres komórki": "source_address",
        "Liczba oczekujących": "no_of_ppl_waiting",
        "Liczba osob skreślonych": "no_of_ppl_checked",
        "Średni czas oczekiwania": "avg_waiting_time"
    }

    missing_columns = (
        set(column_mapping) - set(df.columns)
    )

    if missing_columns:
        raise ValueError(
            f"Brak kolumn: {missing_columns}"
        )

    df = df.rename(columns=column_mapping)

    df = df[
        list(column_mapping.values())
        + ["source_row_num"]
    ].copy()

    for column in df.select_dtypes(
        include=["object", "string"]
    ).columns:

        df[column] = df[column].str.strip()

    df = df.replace("", None)

    source_columns = list(column_mapping.values())

    df["source_row_hash"] = df[source_columns].apply(
        lambda row: hashlib.sha256(
            json.dumps(
                row.tolist(),
                ensure_ascii=False,
                default=str
            ).encode("utf-8")
        ).hexdigest(),
        axis=1
    )

    numeric_columns = [
        "year",
        "month",
        "no_of_ppl_waiting",
        "no_of_ppl_checked",
        "avg_waiting_time"
    ]

    for column in numeric_columns:

        df[column] = (
            df[column]
            .astype("string")
            .str.replace(r"\s+", "", regex=True)
            .replace("", pd.NA)
    )

        df[column] = pd.to_numeric(
            df[column],
            errors="raise"
        ).astype("Int64")

    address_df = pd.DataFrame(
        df["source_address"]
        .fillna("")
        .apply(parse_address)
        .tolist(),
        index=df.index
    )

    df = pd.concat(
        [df, address_df],
        axis=1
    )

    df["nfz_code"] = df["nfz_code"].str.zfill(2)

    df["load_batch_id"] = batch_id
    df["source_file_name"] = file_name

    df["info_date"] = None

    return df



@task(name="Validate data")
def validate_data(df):

    if df.empty:
        raise ValueError("Plik nie zawiera danych")

    required_columns = [
        "year",
        "month",
        "nfz_code",
        "voivodeship",
        "healthcare_benefits_code",
        "benefits_name",
        "category",
        "provider_code",
        "provider_name",
        "internal_provider_name",
        "no_of_ppl_waiting",
        "avg_waiting_time"
    ]

    for column in required_columns:

        missing = df[column].isna()

        if missing.any():
            rows = df.loc[
                missing, "source_row_num"
            ].tolist()[:10]

            raise ValueError(
                f"Brak wartości w {column}. "
                f"Wiersze Excel: {rows}"
            )

    if not df["year"].between(2000, 2100).all():
        raise ValueError("Niepoprawny rok")

    if not df["month"].between(1, 12).all():
        raise ValueError("Niepoprawny miesiąc")

    numeric_columns = [
        "no_of_ppl_waiting",
        "no_of_ppl_checked",
        "avg_waiting_time"
    ]

    for column in numeric_columns:

        if (df[column].dropna() < 0).any():
            raise ValueError(
                f"Ujemne wartości w {column}"
            )

    return df



@task(name="Load data into SQL Server")
def load_data(df, batch_id, rows_raw):

    logger = get_run_logger()

    df = df.copy()

    df["month"] = (
        df["month"].astype(str).str.zfill(2)
    )

    df = df.astype(object).where(
        pd.notna(df), None
    )

    with engine.begin() as conn:

        df.to_sql(
            name="nfz_raw_wait_times",
            schema="rds",
            con=conn,
            if_exists="append",
            index=False,
            chunksize=500
        )

        rows_loaded = conn.execute(
            text("""
                SELECT COUNT(*)
                FROM rds.nfz_raw_wait_times
                WHERE load_batch_id = :batch_id
            """),
            {"batch_id": batch_id}
        ).scalar_one()

        if rows_loaded != rows_raw:
            raise ValueError(
                "Liczba załadowanych rekordów "
                "nie zgadza się z liczbą źródłową"
            )

        result = conn.execute(
            text("""
                UPDATE rds.load_batch
                SET
                    status = 'SUCCESS',
                    load_end_dt = SYSUTCDATETIME(),
                    rows_raw = :rows_raw,
                    rows_loaded = :rows_loaded,
                    error_message = NULL
                WHERE load_batch_id = :batch_id
                AND status = 'STARTED'
            """),
            {
                "batch_id": batch_id,
                "rows_raw": rows_raw,
                "rows_loaded": rows_loaded
            }
        )

        if result.rowcount != 1:
            raise RuntimeError(
                "Nie udało się zakończyć batcha"
            )

    logger.info(
        f"Załadowano {rows_loaded} rekordów. "
        f"Batch ID: {batch_id}"
    )



@task(name="Register failed batch")
def fail_batch(batch_id, error_message, rows_raw):

    with engine.begin() as conn:

        conn.execute(
            text("""
                UPDATE rds.load_batch
                SET
                    status = 'FAILED',
                    load_end_dt = SYSUTCDATETIME(),
                    rows_raw = :rows_raw,
                    rows_loaded = 0,
                    error_message = :error_message
                WHERE load_batch_id = :batch_id
                AND status = 'STARTED'
            """),
            {
                "batch_id": batch_id,
                "rows_raw": rows_raw,
                "error_message": error_message[:1000]
            }
        )




@flow(name="Load single NFZ file")
def load_single_file(file_path):

    logger = get_run_logger()

    batch_id = None
    rows_raw = 0

    try:

        file_hash = calculate_hash(file_path)

        batch_id = register_batch(
            file_path,
            file_hash
        )

        if batch_id is None:
            return "SKIPPED"

        df = extract_excel(file_path)

        rows_raw = len(df)

        df = transform_data(
            df,
            batch_id,
            file_path.name
        )

        df = validate_data(df)

        load_data(
            df,
            batch_id,
            rows_raw
        )

        return "SUCCESS"

    except Exception as error:

        logger.error(
            f"Błąd pliku {file_path.name}: {error}"
        )

        if batch_id is not None:

            fail_batch(
                batch_id,
                str(error),
                rows_raw
            )

        raise




@flow(name="NFZ Wait Times ETL")
def nfz_pipeline():

    logger = get_run_logger()

    files = discover_files()

    logger.info(
        f"Znaleziono {len(files)} plików"
    )

    success = 0
    skipped = 0
    failed = 0

    for file_path in files:

        try:

            result = load_single_file(file_path)

            if result == "SUCCESS":
                success += 1

            elif result == "SKIPPED":
                skipped += 1

        except Exception as error:

            failed += 1

            logger.error(
                f"Nie załadowano {file_path.name}: "
                f"{error}"
            )

    logger.info(
        f"Podsumowanie: "
        f"SUCCESS={success}, "
        f"SKIPPED={skipped}, "
        f"FAILED={failed}"
    )

    if failed > 0:
        raise RuntimeError(
            f"Nie udało się załadować "
            f"{failed} plików"
        )




if __name__ == "__main__":

    nfz_pipeline()
