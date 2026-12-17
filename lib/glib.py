from googleapiclient.discovery import build
import httplib2 
import googleapiclient.discovery
from oauth2client.service_account import ServiceAccountCredentials


def google_clear_sheet(sheet_name, service, spreadsheet_id, range_for_clear_data='A1:AZ'):
    print('Clearing [{}] range of [{}] sheet of [{}] spreadsheet...'.format(range_for_clear_data, sheet_name, spreadsheet_id))
    range_all = '{}!{}'.format( sheet_name, range_for_clear_data )
    body = {}
    resultClear = service.spreadsheets( ).values( ).clear( spreadsheetId=spreadsheet_id, range=range_all,
                                                       body=body ).execute( )


def google_sheet_fulfill(google_sheets_service, spreadsheet_id, sheet_name, values):
    google_clear_sheet(sheet_name, google_sheets_service, spreadsheet_id)
    print('Storing prices of instrumets to the sheet {}'.format(sheet_name))
    body = {
        'valueInputOption' : 'RAW',
        'data' : [
            {'range' : sheet_name, 'values' : values},
        ]
    }
    # print(body)
    r = google_sheets_service.spreadsheets().values().batchUpdate(spreadsheetId=spreadsheet_id, body=body).execute()


def google_sheet_store_portfolio_dataframe(values, google_sheet_name, google_project_credentials_file, google_spreadsheet_id):
    # GOOGLE_SHEETS_CREDENTIALS_FILE = os.environ['GOOGLE_PROJECT_CREDENTIALS_FILE_PATH']  # Имя файла с закрытым ключом, вы должны подставить свое
    # Читаем ключи из файла
    credentials = ServiceAccountCredentials.from_json_keyfile_name(google_project_credentials_file,
                                                            ['https://www.googleapis.com/auth/spreadsheets',
                                                                     'https://www.googleapis.com/auth/drive'])
    print("Auth process in Google Sheets")
    httpAuth = credentials.authorize(httplib2.Http()) # Авторизуемся в системе
    service = googleapiclient.discovery.build('sheets', 'v4', http = httpAuth) # Выбираем работу с таблицами и 4 версию API
    # print("service: ")
    #if( not existingSpreadSheeId):
    #    print("Creating google sheet file...")
    #    spreadsheet = service.spreadsheets().create(body = {
    #                                                       'properties': {'title': 'Первый тестовый документ', 'locale': 'ru_RU'},
    #                                                       'sheets': [{'properties': {'sheetType': 'GRID',
    #                                                       'sheetId': 0,
    #                                                       'title': 'INVESTMENTS ALL',
    #                                                       'gridProperties': {'rowCount': 100, 'columnCount': 15}}}]
    #                                                        }).execute()
    #    print('Created spreadsheet with id: ', spreadsheet['spreadsheetId'])
    #    spreadsheet_Id = spreadsheet['spreadsheetId']
    #else:
    # spreadsheet_Id = existingSpreadSheeId #spreadsheet['spreadsheetId'] # сохраняем идентификатор файла
    print("Google Sheet URL: ",'https://docs.google.com/spreadsheets/d/' + google_spreadsheet_id)
    print("Replacing NaN values in a dataframe before saving to google sheet...")
    print("Google service: {}".format(service))
    # data.fillna("NaNo", inplace = True)
    # values = []
    # values.append(['name ('+getDateTime()+')',''' '%FromTotalInvestments' ''',''' 'yield_of_bond' ''', 'ticker', 'currency','instrument_type','quantity', 'average_buy_price', 'expected_yield', 'investments'])
    # for index, row in data.iterrows():
    #     values.append([\
    #                    '' if row['name']==None else row['name'] , \
    #                    #row['%FromTotalInvestments'],\
    #                    #row['yield_of_bond'],
    #                    row['ticker'],\
    #                    row['currency'], \
    #                    row['instrument_type'], \
    #                    row['quantity'], \
    #                    row['average_buy_price'], \
    #                    row['expected_yield'], \
    #                    row['investments']
    #                   ])
    ### Clearing sheets from old data
    # numOfColumns = 20
    # numOfRows = 200
    # values_for_clearing = []
    ## fulfill columns
    # listWithColumns = [''] * numOfColumns
    ## fulfill rows 
    # for i in range(numOfRows):
        # values_for_clearing.append(listWithColumns)
    # google_sheet_fulfill(service,google_spreadsheet_id,google_sheet_name, values_for_clearing)
    ### Fullfill sheets with business data
    google_sheet_fulfill(service,google_spreadsheet_id,google_sheet_name, values)