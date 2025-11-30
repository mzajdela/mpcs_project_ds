import time

def add(x, y):
    return x + y


def delayed_add(x, y):
    time.sleep(5)
    return x + y

def bad_func():
    return 1 / 0
