"""logger.py - log() prints to console and log file"""
import time

log_file = None          # set by main.py


def open_log(path):
    global log_file
    log_file = open(path, "w", encoding="utf-8")


def log(message):
    line = "[" + time.strftime("%H:%M:%S") + "] " + message
    print(line, flush=True)
    if log_file is not None:
        log_file.write(line + "\n")
        log_file.flush()