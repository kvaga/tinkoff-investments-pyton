from t_tech.invest import PortfolioPosition, InstrumentIdType
import pandas as pd
from datetime import datetime


def get_date_time():
    dt = datetime.now()
    return dt.strftime("%Y.%m.%d %H:%M:%S")

def cast_money(v):
    return v.units + v.nano / 1e9 # nano - 9 нулей

def get_bonds_dataframe_from_portfolio(client, acc):
    portfolio = client.operations.get_portfolio(account_id=acc.id)
    df = pd.DataFrame([portfolio_pose_bond_todict(p, acc, client) for p in portfolio.positions if p.instrument_type == "bond"])
    return df

def get_bond_emitent_info(client, p):
    bond = client.instruments.bond_by(
                 id_type=InstrumentIdType.INSTRUMENT_ID_TYPE_UID,
                 id=p.instrument_uid
    ).instrument
    # 2. Получаем информацию об активе
    asset = client.instruments.get_asset_by(id=bond.asset_uid).asset
    # 3. Если у актива привязан бренд, запрашиваем его название
    issuer_name = asset.name
    if asset.brand and asset.brand.uid:
                     brand = client.instruments.get_brands_by(id=asset.brand.uid)
                     issuer_name = brand.name        
                     print(f"Выпуск: {bond.name} | Эмитент: {issuer_name}")
                     return issuer_name

def portfolio_pose_bond_todict(p, acc, client):
        # print(p)
        # 1. Получаем данные облигации и её asset_uid
        # issuer_name = get_bond_emitent_info(client, p)
        r = {
            'name': p.ticker or p.figi, 
            'figi': p.figi,
            'ticker': p.figi,
            'quantity': cast_money(p.quantity),
            'expected_yield': cast_money(p.expected_yield),
            'instrument_type': p.instrument_type,
            'average_buy_price': cast_money(p.average_position_price),
            'currency': p.average_position_price.currency,
            'nkd': cast_money(p.current_nkd),
            'current_price': cast_money(p.current_price),
            'account_id' : acc.id,
            'account_name': acc.name
        }
        return r

def print_portfolio_bonds_info(bonds, acc):
    print(f"Счёт {acc.id} ({acc.name}): облигаций — {len(bonds)}")
    for b in bonds:
        qty = cast_money(b.quantity)
        print(f" accountId: {acc.id} | accountName: {acc.name}|  - ticker/figi: {b.ticker or b.figi} | uid: {b.instrument_uid} | кол-во: {qty} | cur: {b.average_position_price.currency} | avg_buy_price: { cast_money(b.average_position_price) } | nkd: { cast_money(b.current_nkd) } | expected_yield: { cast_money(b.expected_yield) }")
