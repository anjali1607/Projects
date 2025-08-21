import os                                           # importing os module for environment variables
import pandas as pd
from sqlalchemy import create_engine 
import pyodbc                                       #print(pyodbc.drivers()) #(--Checking all the drivers)
from dotenv import load_dotenv       # importing necessary functions from dotenv library

# loading variables from .env file
load_dotenv(dotenv_path='config/.env') 

class DatabaseConnector:
    def __init__(self):
        self.server = os.getenv("DB_SERVER")
        self.database = os.getenv("DB_DATABASE")
        self.driver = os.getenv("DB_DRIVER")

 # Build connection string
        self.connection_str = f"mssql+pyodbc://@{self.server}/{self.database}?driver={self.driver.replace(' ', '+')}"

        # Create engine
        self.engine = create_engine(self.connection_str, fast_executemany=True)
        # # Load to SQL Server
        # df.to_sql('sales_txn', engine, if_exists='replace', index=False)
        print("✅ Data loaded successfully!")

"""
# Below code is to directly connect to and write to Db 
'''
# # accessing and printing value
# DB_SERVER = os.getenv("DB_SERVER")   
# DB_DATABASE = os.getenv("DB_DATABASE")     #print(os.getenv("DB_SERVER"))
# DB_DRIVER = os.getenv("DB_DRIVER")

# server = DB_SERVER
# database = DB_DATABASE
# driver = DB_DRIVER

# # print("Working directory:", os.getcwd()) #This parent directory that is "Projects" need to be the cwd in order to acess env_variable
# # print(DB_SERVER +' '+DB_DATABASE+' '+ DB_DRIVER+" "+'Here it is accepting the server info')

# connection_str = f"mssql+pyodbc://@{server}/{database}?driver={driver.replace(' ', '+')}"

# # Create SQLAlchemy engine
# engine = create_engine(connection_str, fast_executemany=True)

# # Load to SQL Server
# # df.to_sql('sales_txn', engine, if_exists='replace', index=False)
# #
# print("✅ Data loaded successfully!")
''' """