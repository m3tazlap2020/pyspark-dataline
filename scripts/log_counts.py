import os
import sys

LOG_DIR = "D:/Documents/Coding/Projects/Spark_Data_Pipline/logs"
LOG_FILE = os.path.join(LOG_DIR, "ingest_counts.log")
SEQ_FILE = os.path.join(LOG_DIR, ".json_seq")

os.makedirs(LOG_DIR, exist_ok=True)

body = sys.stdin.read()
lines = [line.strip() for line in body.splitlines() if line.strip()]
dropped = sum(1 for line in lines if line == "dropped")
kept = sum(1 for line in lines if line == "kept")

seq = 0
if os.path.exists(SEQ_FILE):
    with open(SEQ_FILE, "r", encoding="utf-8") as f:
        text = f.read().strip()
        if text.isdigit():
            seq = int(text)

seq += 1
with open(SEQ_FILE, "w", encoding="utf-8") as f:
    f.write(str(seq))

entry = f"json {seq}: {dropped},{kept}\n"
with open(LOG_FILE, "a", encoding="utf-8") as f:
    f.write(entry)
    f.flush()

sys.stdout.write(entry)
