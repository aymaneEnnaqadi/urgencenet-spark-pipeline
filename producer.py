"""Synthetic emergency-room events for UrgenceNet.ma.

Written from the project spec (it is not the teacher's official generator).

    python producer.py --mode file --n 50000     # writes data/urgences_history.jsonl
    python producer.py --mode kafka --rate 20    # live events, Ctrl+C to stop

Deliberate imperfections:
  - about 5% of events are delivered 1 to 15 minutes late (event_time stays correct)
  - about 2% of events are sent twice (same visit_id and status)
  - about 2% of transfers break the "another group only via a CHU" rule,
    and a few patients are transferred many times or sent back (used in Partie 6)
"""
import argparse
import heapq
import itertools
import json
import os
import random
import time
from datetime import datetime, timezone
from pathlib import Path

DATA = Path(__file__).resolve().parent / "data"

LATE_RATE = 0.05
DUPLICATE_RATE = 0.02
RULE_BREAK_RATE = 0.02      # transfers to another group's non-CHU facility
SEND_BACK_RATE = 0.10       # transferred again, back to where the patient came from
COMPLEX_PATIENT_RATE = 0.003  # patients who are transferred again and again

DEPARTMENTS = ["Traumatologie", "Cardiologie", "Pédiatrie", "Neurologie",
               "Pneumologie", "Médecine générale"]
DEPARTMENT_WEIGHTS = [25, 15, 18, 8, 12, 22]
PRIORITY_WEIGHTS = [5, 15, 35, 30, 15]                    # priorities 1 to 5
MEDIAN_WAIT = {1: 4, 2: 12, 3: 30, 4: 50, 5: 70}          # minutes
CITY_WAIT_FACTOR = {"Casablanca": 1.2, "Rabat": 0.95, "Marrakech": 1.05, "Tanger": 0.85}
CITY_CODE = {"Casablanca": "CAS", "Rabat": "RAB", "Marrakech": "MAR", "Tanger": "TAN"}
VISIT_WEIGHT = {"CHU": 6, "HOPITAL_REGIONAL": 3, "CLINIQUE": 1.5, "CENTRE_SANTE": 1}
TRANSFER_RATE = {"CHU": 0.02, "HOPITAL_REGIONAL": 0.07, "CLINIQUE": 0.10, "CENTRE_SANTE": 0.20}
DESKS_PER_CITY = 6


def iso(ts):
    return datetime.fromtimestamp(int(ts), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class Generator:
    def __init__(self, facilities, rng, patients, visit_prefix=""):
        self.facilities = facilities
        self.by_id = {f["facility_id"]: f for f in facilities}
        self.weights = [VISIT_WEIGHT[f["type"]] for f in facilities]
        self.rng = rng
        self.patients = patients
        self.visit_prefix = visit_prefix
        self.visits = itertools.count(1)

    def desk(self, city, ts):
        """Desks work 20 minutes then pause 10, so activity sessions really end."""
        on = [d for d in range(DESKS_PER_CITY) if (ts / 60 + d * 5) % 30 < 20]
        return f"T-{CITY_CODE[city]}-{self.rng.choice(on) + 1:02d}"

    def destination(self, origin, previous):
        rng = self.rng
        if previous and rng.random() < SEND_BACK_RATE:
            back = self.by_id[previous]
            if back["hospital_group"] == origin["hospital_group"] or back["type"] == "CHU":
                return back
        others = [f for f in self.facilities if f is not origin]
        same_group = [f for f in others if f["hospital_group"] == origin["hospital_group"]]
        other_group = [f for f in others if f["hospital_group"] != origin["hospital_group"]]
        if rng.random() < RULE_BREAK_RATE:
            return rng.choice([f for f in other_group if f["type"] != "CHU"])
        if rng.random() < 0.15:
            return rng.choice([f for f in other_group if f["type"] == "CHU"])
        return rng.choices(same_group, [VISIT_WEIGHT[f["type"]] for f in same_group])[0]

    def journey(self, start):
        """All events of one patient. Each transfer opens a new visit at the destination."""
        rng = self.rng
        patient = f"P-{rng.randint(1, self.patients):05d}"
        complex_patient = rng.random() < COMPLEX_PATIENT_RATE
        facility = rng.choices(self.facilities, self.weights)[0]
        department = rng.choices(DEPARTMENTS, DEPARTMENT_WEIGHTS)[0]
        priority = rng.choices([1, 2, 3, 4, 5], PRIORITY_WEIGHTS)[0]
        previous, arrived = None, start
        for _ in range(8):
            city = facility["city"]
            wait = MEDIAN_WAIT[priority] * CITY_WAIT_FACTOR[city] * rng.lognormvariate(0, 0.5)
            wait_s = int(min(wait, 240) * 60)
            triaged = arrived + wait_s * rng.uniform(0.1, 0.6)
            care = arrived + wait_s
            left = care + rng.uniform(20, 180) * 60
            target = None
            if rng.random() < (0.8 if complex_patient else TRANSFER_RATE[facility["type"]]):
                target = self.destination(facility, previous)

            base = {
                "visit_id": f"V-{self.visit_prefix}{next(self.visits):07d}",
                "patient_id": patient, "facility_id": facility["facility_id"], "city": city,
                "status": None, "priority": priority, "wait_minutes": None,
                "department": department, "desk_id": None, "transfer_to": None, "event_time": None,
            }
            yield arrived, {**base, "status": "ARRIVED", "priority": None, "event_time": iso(arrived)}
            yield triaged, {**base, "status": "TRIAGED", "desk_id": self.desk(city, triaged),
                            "event_time": iso(triaged)}
            yield care, {**base, "status": "CARE_STARTED", "wait_minutes": wait_s // 60,
                         "event_time": iso(care)}
            if target is None:
                yield left, {**base, "status": "DISCHARGED", "event_time": iso(left)}
                return
            yield left, {**base, "status": "TRANSFERRED", "transfer_to": target["facility_id"],
                         "event_time": iso(left)}
            previous, facility = facility["facility_id"], target
            arrived = int(left + rng.uniform(15, 60) * 60)

    def deliveries(self, start):
        """(delivery time, event) for one journey, with late events and duplicates."""
        for ts, event in self.journey(start):
            late = self.rng.uniform(60, 900) if self.rng.random() < LATE_RATE else 0
            yield ts + late, event
            if self.rng.random() < DUPLICATE_RATE:
                yield ts + late + self.rng.uniform(1, 60), event

    def stream(self, start, rate, daily_cycle=False, emit_from=0):
        """Endless (delivery time, event) in delivery order, about `rate` events per second."""
        sample = Generator(self.facilities, random.Random(0), self.patients)
        per_journey = sum(len(list(sample.deliveries(0))) for _ in range(2000)) / 2000
        heap, order, clock = [], itertools.count(), start
        while True:
            speed = rate / per_journey
            if daily_cycle:         # quiet at night, busy in the day
                hour = clock / 3600 % 24
                speed *= 0.4 if hour < 7 else 1.3 if hour < 22 else 0.85
            clock += self.rng.expovariate(speed)
            while heap and heap[0][0] <= clock:
                ts, _, event = heapq.heappop(heap)
                yield ts, event
            for ts, event in self.deliveries(int(clock)):
                if ts >= emit_from:
                    heapq.heappush(heap, (ts, next(order), event))


def run_file(args, facilities):
    start = datetime.fromisoformat(args.start).replace(tzinfo=timezone.utc).timestamp()
    gen = Generator(facilities, random.Random(args.seed), patients=9000)
    events = gen.stream(start, rate=args.n / (7 * 86400), daily_cycle=True)
    out = Path(args.output)
    with out.open("w", encoding="utf-8") as f:
        for _, event in itertools.islice(events, args.n):
            f.write(json.dumps(event, ensure_ascii=False) + "\n")
    print(f"{args.n} events written to {out}")


def run_kafka(args, facilities):
    from kafka import KafkaProducer     # only needed in this mode

    producer = KafkaProducer(bootstrap_servers=args.bootstrap)
    now = time.time()
    # The start time in visit_id keeps IDs unique between runs. Otherwise Spark would
    # treat events from a second run as duplicates of the first.
    gen = Generator(facilities, random.Random(args.seed if args.seed_given else None),
                    patients=99999, visit_prefix=str(int(now)))
    print("Preparing visits already in progress...", flush=True)
    # Simulate the last 8 hours silently, so every status appears from the first second.
    events = gen.stream(now - 8 * 3600, args.rate, emit_from=now)
    sent, last_report, stop_at = 0, time.time(), None
    try:
        for ts, event in events:
            pause = ts - time.time()
            if stop_at is None:         # count from the first event, not from the preparation
                stop_at = time.time() + args.duration if args.duration else float("inf")
            if max(ts, time.time()) > stop_at:
                break
            if pause > 0:
                time.sleep(pause)
            # Same key = same partition, so the events of one visit stay in order.
            producer.send(args.topic, key=event["visit_id"].encode(),
                          value=json.dumps(event, ensure_ascii=False).encode("utf-8"))
            sent += 1
            if time.time() - last_report >= 10:
                print(f"{sent} events sent", flush=True)
                last_report = time.time()
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()
        producer.close()
        print(f"Stopped. {sent} events sent to {args.topic}")


def main():
    p = argparse.ArgumentParser(description="UrgenceNet event generator")
    p.add_argument("--mode", choices=["file", "kafka"], required=True)
    p.add_argument("--n", type=int, default=50000, help="number of events (file mode)")
    p.add_argument("--output", default=str(DATA / "urgences_history.jsonl"))
    p.add_argument("--start", default="2026-11-09", help="first day of the history (file mode)")
    p.add_argument("--rate", type=float, default=20, help="events per second (kafka mode)")
    p.add_argument("--duration", type=float, help="stop after this many seconds (kafka mode)")
    p.add_argument("--topic", default="urgences")
    p.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"))
    p.add_argument("--seed", type=int, help="file mode uses 42 by default")
    args = p.parse_args()
    args.seed_given = args.seed is not None
    if args.seed is None:
        args.seed = 42

    with open(DATA / "facilities.json", encoding="utf-8") as f:
        facilities = [json.loads(line) for line in f if line.strip()]
    (run_file if args.mode == "file" else run_kafka)(args, facilities)


if __name__ == "__main__":
    main()
