import os
from lib.commonlib import log
import lib.moexlib
import lib.glib

if __name__ == "__main__":
    SPREADSHEET_ID=os.environ["GOOGLE_SHEET_MOEX_SPREADSHEET_ID"]
    BONDS_MARKET_DATA_SHEET_NAME=os.environ["GOOGLE_SHEET_MOEX_SHEET_NAME_BONDS_MARKET_DATA"]
    BONDS_SECURITIES_SHEET_NAME=os.environ["GOOGLE_SHEET_MOEX_SHEET_NAME_BONDS_SECURITIES"]
    MOEX_HOST_PREFIX = "https://moex.com"
    CERT_PATH =  os.environ["REQUESTS_CA_BUNDLE"] 
    google_project_credentials_file=os.environ['GOOGLE_PROJECT_CREDENTIALS_FILE_PATH']
    log("Getting Bonds info from [{}] site".format(MOEX_HOST_PREFIX))
    bonds_info=lib.moexlib.fetch_moex_bonds_market_date(MOEX_HOST_PREFIX, CERT_PATH)
    log("Received bonds info from [{}] site".format(MOEX_HOST_PREFIX))
    log("Uploading bond's market data to the [{}] sheet of the [{}] spreadsheet".format(BONDS_MARKET_DATA_SHEET_NAME,SPREADSHEET_ID))
    lib.glib.google_sheet_store_portfolio_dataframe(bonds_info["market_data"], BONDS_MARKET_DATA_SHEET_NAME, google_project_credentials_file, SPREADSHEET_ID, "A1:BZ")
    log("Uploaded bond's market data to the [{}] sheet of the [{}] spreadsheet".format(BONDS_MARKET_DATA_SHEET_NAME,SPREADSHEET_ID))
    log("Uploading bond's securities to the [{}] sheet of the [{}] spreadsheet".format(BONDS_SECURITIES_SHEET_NAME,SPREADSHEET_ID))
    lib.glib.google_sheet_store_portfolio_dataframe(bonds_info["securities"], BONDS_SECURITIES_SHEET_NAME, google_project_credentials_file, SPREADSHEET_ID, "A1:BZ")
    log("Uploaded bond's securities to the [{}] sheet of the [{}] spreadsheet".format(BONDS_SECURITIES_SHEET_NAME, SPREADSHEET_ID))
