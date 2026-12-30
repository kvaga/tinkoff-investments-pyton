import requests
import gspread
import os
import lib.httplib
from lib.commonlib import log, get_formatted_current_timstamp

def moex_get_traded_boards_bonds(moex_host, verify=False):
    market = 'bonds'
    tradedBoards = []
    url = "{}/iss/engines/stock/markets/{}/boards.json".format(moex_host, market);
    response=lib.httplib.http_get_json(url, verify)
    for item in response['boards']['data']:
        tradedBoards.append([item[2], item[3], market])
    return tradedBoards        

def fetch_moex_bonds_data_with_emitents(moex_host, verify=False):
            start=0
            tradedBoards = []
            columns_added=False
            while True:
                url = "{}/iss/securities.json?engine=stock&market=bonds&is_trading=1&iss.meta=off&iss.only=securities&start={}".format(moex_host, start)
                response=lib.httplib.http_get_json(url, verify)
                count_of_rows=0
                rows = response["securities"]["data"]
                if not rows:
                    break
                if not columns_added:
                    tradedBoards.append(response["securities"]["columns"])
                    tradedBoards[0][0]="{} [{}]".format(tradedBoards[0][0],get_formatted_current_timstamp())
                    columns_added=True
                for item in rows:
                    count_of_rows+=1
                    tradedBoards.append(item)
                start+=count_of_rows
            return tradedBoards

def fetch_moex_bonds_market_data(moex_host, verify=False):
    array_bonds_market_data=[]
    array_bonds_securities=[]
    traded_baords_bonds=moex_get_traded_boards_bonds(moex_host, verify)
    bol_market_data_columns_adeed=False
    bol_securities_columns_adeed=False
    for board in traded_baords_bonds:
        board_id=board[0]
        url="{}/iss/engines/stock/markets/bonds/boards/{}/securities.json".format(moex_host, board_id)
        data = lib.httplib.http_get_json(url, verify)
        if data['marketdata']['data']:
            if not bol_market_data_columns_adeed:
                array_bonds_market_data.append(data['marketdata']['columns'])
                array_bonds_market_data[0][0]="{} [{}]".format(array_bonds_market_data[0][0],get_formatted_current_timstamp())
                bol_market_data_columns_adeed=True
            for item in data['marketdata']['data']:
                array_bonds_market_data.append(item)
        if data['securities']['data']:
            if not bol_securities_columns_adeed:
                array_bonds_securities.append(data['securities']['columns'])
                array_bonds_securities[0][0]="{} [{}]".format(array_bonds_market_data[0][0],get_formatted_current_timstamp())
                bol_securities_columns_adeed=True
            for item in data['securities']['data']:
                array_bonds_securities.append(item)
    bonds_info ={
        "market_data": array_bonds_market_data,
        "securities": array_bonds_securities
    }
    return bonds_info
