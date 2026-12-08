from pyspark.sql import SparkSession,DataFrame
import psycopg2

def readFromDb(session : SparkSession, conf : dict) -> DataFrame:
    """ Read the currect untreated day data from the database to be transformed
    Args :
        - session (SparkSession) : the intial spark session with the db driver to use to read from database
        - cong (dict) : the dictionary that contain the connection parametres
    """
    url = f"jdbc:postgresql://{conf['POSTGRES_HOST']}:{conf['POSTGRES_PORT']}/{conf['POSTGRES_DB']}"
    connection_properties = {
        "user":conf["POSTGRES_USER"],
        "password":conf["POSTGRES_PASSWORD"],
        "driver":"org.postgresql.Driver"
    }
    # every untreated row is >= MIN(event_time), so only the upper bound is needed
    condition = "treated = FALSE AND event_time < ( SELECT MIN(event_time) FROM stg.rides_stream WHERE treated = FALSE ) + INTERVAL '1 day'"
    query = f"( SELECT * FROM stg.rides_stream WHERE {condition}) AS Todays_Data"
    return session.read.jdbc(
        url=url,
        table=query,
        properties=connection_properties
    )


def writeToDb(df : DataFrame, conf : dict):
    """Write cleaned DataFrame to the warehouse database
    Args:
        - df (DataFrame) : The cleaned dataframe we want to write to the database
        - conf (dict) : the dictionary that contain the connection parametres
    """
    url = f"jdbc:postgresql://{conf['POSTGRES_HOST']}:{conf['POSTGRES_PORT']}/{conf['WAREHOUSE_DB']}"
    connection_properties = {
        "user":conf["POSTGRES_USER"],
        "password":conf["POSTGRES_PASSWORD"],
        "driver":"org.postgresql.Driver"
    }
    df.drop("treated").write.jdbc(
        url=url,
        properties=connection_properties,
        table=conf["WAREHOUSE_TABLE"],
        mode="append"
    )


def markTreated(ride_ids : list, conf : dict):
    """Flag the processed rides in the staging table so the next run picks up the following day
    Args:
        - ride_ids (list) : the ride_id of every row that was written to the warehouse
        - conf (dict) : the dictionary that contain the connection parametres
    """
    with psycopg2.connect(
        host=conf["POSTGRES_HOST"],
        port=conf["POSTGRES_PORT"],
        dbname=conf["POSTGRES_DB"],
        user=conf["POSTGRES_USER"],
        password=conf["POSTGRES_PASSWORD"],
    ) as conn, conn.cursor() as cur:
        cur.execute(
            "UPDATE stg.rides_stream SET treated = TRUE WHERE ride_id = ANY(%s)",
            (ride_ids,)
        )
