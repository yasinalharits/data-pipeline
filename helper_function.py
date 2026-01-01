# load env variable
import os
import sqlalchemy
import pandas as pd
from dotenv import load_dotenv
from datetime import datetime
from sqlalchemy import create_engine
env_path = '.env'
load_dotenv(env_path)

model_path = os.getenv("MODEL_PATH")
DB_USER = os.getenv("DB_USER")
DB_PASS = os.getenv("DB_PASS")
DB_HOST = os.getenv("DB_HOST")
DB_NAME_LOG = os.getenv("DB_NAME_LOG")
TABLE_LOG = os.getenv("TABLE_LOG")
SCHEMA_LOG = os.getenv("SCHEMA_LOG")


def read_sql(table_name:str):
    """
    open file.sql,
    proses:
        - dengan query dari models, ambil data berdasarkan nama tabel
    """
    with open(file=f"{model_path}{table_name}.sql", mode='r') as file:
        content = file.read()
    return content

def create_log_msg(step,process,status,source,table_name,error_msg):
    """
    setiap kali kita melakukan ETL akan ada log messagenya, jadi ketahuan setiap perubahan yang terjadi pada data pipeline kita dan terekam dalam log
    """
    log_msg = {
        'step': step,
        'process': process,
        'status': status,
        'source': source,
        'table_name': table_name,
        'etl_date': datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        'error_msg': error_msg
    }

def etl_log(log_msg:dict):
    """
    membuat log ETL process,
    process:
        - create connection to ETL DB (posgresql)
    """
    engine = None
    try:
        # create connection to db
        engine = create_engine(url=f"postgresql://{DB_USER}:{DB_PASS}@{DB_HOST}/{DB_NAME_LOG}") 
        # convert dict to df
        df_log = pd.DataFrame([log_msg])
        # insert log_msg to table log
        df_log.to_sql(name=TABLE_LOG,
                      con=engine,
                      if_exists="append",
                      index=False,
                      schema=SCHEMA_LOG)
    except Exception as e:
        print(f"tidak bisa save log message karena : {str(e)}")
    finally:
        # stop connection
        engine.connect().close()

def read_etl_log(filter_params:dict) -> pd.DataFrame:
    """
    fungsi untuk melihat proses ETL terakhir sudah sampai mana (tgl berapa), bisa difilter sesuai params yg diinginkan
    use case: jika kita ingin melakukan load data terupdate, kita cek data yang sudah diload ada di tgl berapa
    proses:
        - memanfaatkan filter_params untuk memfilter log etl tertentu
    dependencies:
        - read_sql() <helper function>
    """
    engine = None
    try:
        engine = create_engine(url=f"postgresql://{DB_USER}:{DB_PASS}@{DB_HOST}/{DB_NAME_LOG}")
        query = sqlalchemy.text(read_sql(table_name="log"))
        df = pd.read_sql(sql=query, con=engine, params=(filter_params,))
    except Exception as e:
        print(f"read_etl_log error akibat :{e}")
    finally:
        if engine is not None:
            engine.connect().close()