
import hashlib
import requests

from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from openpyxl import load_workbook
from prefect import flow, task, get_run_logger


# ==========================================
# 1. KONFIGURACJA
# ==========================================

BASE_DIR = Path(__file__).resolve().parent.parent

DATA_DIR = BASE_DIR / "dane"

NFZ_URL = (
    "https://gsl.nfz.gov.pl/GSL/GSL/"
    "PobierzPlikDanych"
)

VOIVODESHIPS = {
    "01": "Dolnośląskie",
    "02": "Kujawsko-pomorskie",
    "03": "Lubelskie",
    "04": "Lubuskie",
    "05": "Łódzkie",
    "06": "Małopolskie",
    "07": "Mazowieckie",
    "08": "Opolskie",
    "09": "Podkarpackie",
    "10": "Podlaskie",
    "11": "Pomorskie",
    "12": "Śląskie",
    "13": "Świętokrzyskie",
    "14": "Warmińsko-mazurskie",
    "15": "Wielkopolskie",
    "16": "Zachodniopomorskie"
}


# ==========================================
# 2. OBLICZANIE HASH
# ==========================================

def calculate_hash(content):

    return hashlib.sha256(content).hexdigest()


# ==========================================
# 3. WALIDACJA PLIKU EXCEL
# ==========================================

def validate_excel(content):

    workbook = load_workbook(
        BytesIO(content),
        read_only=True
    )

    try:

        if not workbook.sheetnames:

            raise ValueError(
                "Plik Excel nie zawiera arkuszy"
            )

    finally:

        workbook.close()


# ==========================================
# 4. POBIERANIE JEDNEGO WOJEWÓDZTWA
# ==========================================

@task(
    name="Download NFZ file",
    retries=3,
    retry_delay_seconds=30,
    persist_result=False
)
def download_file(nfz_code, voivodeship, temp_dir):

    logger = get_run_logger()

    file_name = f"{voivodeship}.xlsx"

    file_path = DATA_DIR / file_name

    logger.info(
        f"Pobieram: {file_name}"
    )

    response = requests.get(
        NFZ_URL,
        params={"woj": nfz_code},
        timeout=(15, 180)
    )

    response.raise_for_status()

    content = response.content

    # Sprawdzenie, czy pobrano poprawny Excel

    validate_excel(content)

    new_hash = calculate_hash(content)

    # Sprawdzenie istniejącego pliku

    if file_path.exists():

        old_hash = calculate_hash(
            file_path.read_bytes()
        )

        if old_hash == new_hash:

            logger.info(
                f"SKIPPED: {file_name} "
                f"- plik bez zmian"
            )

            return "SKIPPED"

    # Zapis tymczasowy

    temp_path = Path(temp_dir) / file_name

    temp_path.write_bytes(content)

    logger.info(
        f"DOWNLOADED: {file_name}, "
        f"rozmiar: {len(content)} bajtów"
    )

    return "SUCCESS"


# ==========================================
# 5. GŁÓWNY PIPELINE POBIERANIA
# ==========================================

@flow(name="NFZ Download Files")
def download_nfz_pipeline():

    logger = get_run_logger()

    DATA_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    success = 0
    skipped = 0
    failed = 0

    logger.info(
        "Rozpoczynam pobieranie danych NFZ"
    )

    # Najpierw pobieramy wszystkie pliki
    # do katalogu tymczasowego

    with TemporaryDirectory(
        dir=DATA_DIR
    ) as temp_dir:

        for nfz_code, voivodeship in VOIVODESHIPS.items():

            try:

                result = download_file(
                    nfz_code,
                    voivodeship,
                    temp_dir
                )

                if result == "SUCCESS":

                    success += 1

                elif result == "SKIPPED":

                    skipped += 1

            except Exception as error:

                failed += 1

                logger.error(
                    f"FAILED: {voivodeship}: {error}"
                )

        logger.info(
            f"Podsumowanie: "
            f"SUCCESS={success}, "
            f"SKIPPED={skipped}, "
            f"FAILED={failed}"
        )

        if failed > 0:

            raise RuntimeError(
                f"Nie udało się pobrać "
                f"{failed} plików NFZ"
            )

        # Dopiero po poprawnym pobraniu wszystkich
        # województw aktualizujemy folder dane

        for temp_path in Path(temp_dir).glob("*.xlsx"):

            target_path = DATA_DIR / temp_path.name

            temp_path.replace(target_path)

            logger.info(
                f"Zapisano: {target_path.name}"
            )

    logger.info(
        "Pobieranie danych NFZ zakończone"
    )


# ==========================================
# 6. URUCHOMIENIE
# ==========================================

if __name__ == "__main__":

    download_nfz_pipeline()
