from datetime import datetime

def get_formatted_current_timstamp():
    return datetime.today().strftime('%Y-%m-%d %H:%M:%S')
def log(info):
    print("[{}][INFO] {}".format(get_formatted_current_timstamp(), info))
