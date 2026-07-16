from datetime import datetime


def iso_now():
    return datetime.utcnow().isoformat() + "Z"


def safe_divide(a, b):
    if b == 0:
        return 0
    return round(a / b, 4)