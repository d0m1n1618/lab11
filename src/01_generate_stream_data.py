import csv
import random
import time
from datetime import datetime, timedelta
from pathlib import Path

INPUT_DIR = Path("data/input_stream")
INPUT_DIR.mkdir(parents=True, exist_ok=True)

CATEGORIES = ["books", "electronics", "clothing", "sports", "home"]
STATUSES = ["paid", "pending", "cancelled"]
USERS = [f"u{i:03d}" for i in range(1, 21)]

def generate_batch(batch_id: int, late: bool = False):
    rows = []
    now = datetime.now().replace(second=0, microsecond=0)
    for i in range(10):
        if late:
            event_time = now - timedelta(minutes=random.randint(20, 35))
        else:
            event_time = now + timedelta(minutes=random.randint(0, 8))

        rows.append({
            "event_time": event_time.strftime("%Y-%m-%d %H:%M:%S"),
            "user_id": random.choice(USERS),
            "category": random.choice(CATEGORIES),
            "amount": round(random.uniform(10, 500), 2),
            "status": random.choice(STATUSES)
        })

    file_path = INPUT_DIR / f"events_batch_{batch_id:03d}.csv"
    with open(file_path, "w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=["event_time", "user_id", "category", "amount", "status"]
        )
        writer.writeheader()
        writer.writerows(rows)
    print(f"Utworzono plik: {file_path}")

def main():
    print("Generator danych strumieniowych")
    print("Co 5 sekund zostanie dodany nowy plik CSV do data/input_stream")
    print("Co kilka batchy zostaną dodane dane opóźnione.")

    batch_id = 1

    while True:
        late = batch_id % 5 == 0
        generate_batch(batch_id, late=late)
        batch_id += 1
        time.sleep(5)

if __name__ == "__main__":
    main()