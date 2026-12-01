"""Phase 5: keep the Glue Data Catalog table in sync with our curated data.

The crawler costs money per run, so we only start it when the Glue table is missing
or is missing a column that our data has (for example a new column = schema drift).
"""

import time

from src import config

TABLE_NAME = config.DATASET  # the crawler names the table after the folder: green_tripdata
PARTITION_COLUMNS = ["year", "month"]


# Glue client from our AWS CLI profile
def get_glue_client():
    return config.get_boto3_session().client("glue")


# Column names of the Glue table (normal + partition columns), or None if the table does not exist
def get_table_columns(glue):
    try:
        table = glue.get_table(DatabaseName=config.GLUE_DATABASE, Name=TABLE_NAME)["Table"]
    except glue.exceptions.EntityNotFoundException:
        return None
    columns = [col["Name"] for col in table["StorageDescriptor"]["Columns"]]
    columns += [col["Name"] for col in table.get("PartitionKeys", [])]
    return columns


# Decide if we need to crawl: only when the table is missing or lacks one of our columns
def crawler_is_needed(glue, expected_columns):
    table_columns = get_table_columns(glue)
    if table_columns is None:
        print(f"Glue table {TABLE_NAME} does not exist yet -> crawler needed")
        return True
    missing = [col for col in expected_columns if col not in table_columns]
    if missing:
        print(f"Glue table is missing columns {missing} -> crawler needed")
        return True
    print("Glue table already has all columns -> crawler NOT needed (saves money)")
    return False


# Wait until the crawler is finished, then check that the last crawl succeeded
def wait_for_crawler(glue, max_wait_seconds=900):
    waited = 0
    while waited < max_wait_seconds:
        time.sleep(15)
        waited += 15
        crawler = glue.get_crawler(Name=config.GLUE_CRAWLER)["Crawler"]
        print(f"  crawler state: {crawler['State']} ({waited}s)")
        if crawler["State"] == "READY":
            last = crawler.get("LastCrawl", {})
            if last.get("Status") != "SUCCEEDED":
                raise RuntimeError(f"Crawler finished with status {last.get('Status')}: {last.get('ErrorMessage')}")
            return
    raise RuntimeError(f"Crawler did not finish within {max_wait_seconds} seconds")


# Start the crawler once and wait for it
def run_crawler(glue):
    print(f"Starting Glue crawler {config.GLUE_CRAWLER}")
    try:
        glue.start_crawler(Name=config.GLUE_CRAWLER)
    except glue.exceptions.CrawlerRunningException:
        print("Crawler is already running, waiting for it")
    wait_for_crawler(glue)
    print("Crawler finished successfully")


# Make sure the catalog knows every column we expect; crawl only if it does not
def ensure_catalog_up_to_date(expected_columns):
    glue = get_glue_client()
    if crawler_is_needed(glue, expected_columns):
        run_crawler(glue)
        if crawler_is_needed(glue, expected_columns):
            raise RuntimeError("Glue table still misses columns after crawling")
