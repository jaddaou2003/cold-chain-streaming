"""Streams one reading per fridge every INTERVAL seconds into Kafka.

Usage:
    python simulator.py                    # send to Kafka (KAFKA_BOOTSTRAP)
    python simulator.py --dry-run          # print the messages instead

While it runs, inject.py can make a fridge break down or open its door by
appending a command to the control file (see inject.py).
"""
import argparse
import json
import os
import random
import time

from common import (CONTROL_FILE, KAFKA_BOOTSTRAP, TOPIC, load_fridge_ids,
                    make_event, make_producer, send)
from model import Fridge


class ControlReader:
    """Reads new commands appended to the control file since the last call."""

    def __init__(self, path):
        self.path = path
        self.pos = os.path.getsize(path) if os.path.exists(path) else 0

    def new_commands(self):
        if not os.path.exists(self.path):
            return []
        with open(self.path, encoding="utf-8") as f:
            f.seek(self.pos)
            lines = f.readlines()
            self.pos = f.tell()
        cmds = []
        for line in lines:
            line = line.strip()
            if line:
                try:
                    cmds.append(json.loads(line))
                except json.JSONDecodeError:
                    print(f"[simulator] ignored bad control line: {line}")
        return cmds


def apply_command(cmd, fridges, now):
    fridge = fridges.get(cmd.get("fridge"))
    if fridge is None:
        print(f"[simulator] unknown fridge in command: {cmd}")
        return
    kind = cmd.get("cmd")
    if kind == "breakdown":
        fridge.break_down(now, cmd.get("seconds", 600))
    elif kind == "door":
        fridge.open_door(now, cmd.get("seconds", 45))
    elif kind == "repair":
        fridge.repair()
    print(f"[simulator] applied {cmd}")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default=KAFKA_BOOTSTRAP)
    p.add_argument("--topic", default=TOPIC)
    p.add_argument("--interval", type=float, default=float(os.getenv("INTERVAL", "2.0")),
                   help="seconds between two readings of the same fridge")
    p.add_argument("--door-prob", type=float, default=float(os.getenv("DOOR_PROB", "0.004")),
                   help="probability that a door opens at each tick (per fridge)")
    p.add_argument("--seed", type=int, default=None)
    p.add_argument("--dry-run", action="store_true")
    args = p.parse_args()

    rng = random.Random(args.seed)
    fridges = {fid: Fridge(fid, rng=random.Random(rng.random())) for fid in load_fridge_ids()}
    seq = {fid: 0 for fid in fridges}
    control = ControlReader(CONTROL_FILE)
    producer = None if args.dry_run else make_producer(args.bootstrap)

    print(f"[simulator] {len(fridges)} fridges, one reading every {args.interval}s "
          f"-> {'stdout' if args.dry_run else args.bootstrap + '/' + args.topic}")

    sent, last_report, last_tick = 0, time.time(), time.time()
    try:
        while True:
            now = time.time()
            dt = now - last_tick
            last_tick = now
            for cmd in control.new_commands():
                apply_command(cmd, fridges, now)

            for fid, fridge in fridges.items():
                if rng.random() < args.door_prob:
                    fridge.open_door(now, rng.uniform(20, 60))
                temp, hum = fridge.step(now, dt if dt > 0 else args.interval)
                seq[fid] += 1
                event = make_event(fid, temp, hum, seq[fid])
                if producer is None:
                    print(json.dumps(event))
                else:
                    send(producer, args.topic, event)
                sent += 1

            if now - last_report >= 30:
                temps = ", ".join(f"{f}={fr.temp:.1f}" for f, fr in fridges.items())
                print(f"[simulator] {sent} messages sent | {temps}")
                last_report = now
            time.sleep(max(0.0, args.interval - (time.time() - now)))
    except KeyboardInterrupt:
        pass
    finally:
        if producer is not None:
            producer.flush(10)


if __name__ == "__main__":
    main()
