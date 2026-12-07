
from prefect import flow, get_run_logger

from ingest_nfz_to_rds_local import nfz_pipeline
from transform_rds_to_dw_local import rds_to_dw_pipeline
from publish_dw_to_ads_local import dw_to_ads_pipeline


@flow(name="MASTER NFZ Pipeline")
def master_nfz_pipeline():

    logger = get_run_logger()

    logger.info("START MASTER NFZ PIPELINE")

    try:

        # ==========================================
        # 1. EXCEL -> RDS
        # ==========================================

        logger.info("ETAP 1/3: Excel -> RDS")

        nfz_pipeline()

        logger.info("ETAP 1/3: SUCCESS")


        # ==========================================
        # 2. RDS -> DW
        # ==========================================

        logger.info("ETAP 2/3: RDS -> DW")

        rds_to_dw_pipeline()

        logger.info("ETAP 2/3: SUCCESS")


        # ==========================================
        # 3. DW -> ADS
        # ==========================================

        logger.info("ETAP 3/3: DW -> ADS")

        dw_to_ads_pipeline()

        logger.info("ETAP 3/3: SUCCESS")


    except Exception as error:

        logger.error(
            f"MASTER PIPELINE FAILED: {error}"
        )

        raise


    logger.info(
        "MASTER PIPELINE SUCCESS - "
        "Dane gotowe do raportowania"
    )


if __name__ == "__main__":

    master_nfz_pipeline()
