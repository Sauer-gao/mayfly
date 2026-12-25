"""A shop with two mistakes, for looking at requests that failed."""

import threading
import time

lock = threading.Lock()


def pay(order):
    with lock:
        return total(order)


def total(order):
    with lock:
        return order["price"]


def handler(event, context):
    if event.get("slowly"):
        return {"pays": pay(event)}
    if time.time() < event["valid_from"]:
        raise ValueError("not valid yet")
    return {"pays": event["price"] - event["coupon"]}
