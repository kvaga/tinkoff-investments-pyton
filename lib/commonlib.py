from datetime import datetime

def log(info):
    print("[{}][INFO] {}".format(datetime.today().strftime('%Y-%m-%d %H:%M:%S'), info))
