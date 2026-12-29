"""Inject incidents and failures while the pipeline is running.

Incidents (picked up by the running simulator through the control file):
    python inject.py breakdown F03 --minutes 10   # compressor failure
    python inject.py door F05                      # door left open ~45 s
    python inject.py repair F03                    # end a breakdown early

Failures for the demo (sent straight to Kafka):
    python inject.py duplicate F01                 # same message sent twice
    python inject.py late F02 --minutes 10         # event 10 minutes late
    python inject.py late F02 --minutes 1          # late, but within the watermark

With Docker Compose, run them inside the simulator container:
    docker compose exec simulator python inject.py late F02 --minutes 10
"""
import argparse
import json
from datetime import datetime, timedelta, timezone

from common import CONTROL_FILE, KAFKA_BOOTSTRAP, TOPIC, make_event, make_producer, send


def write_control(cmd):
    with open(CONTROL_FILE, "a", encoding="utf-8") as f:
        f.write(json.dumps(cmd) + "\n")
    print(f"control command written: {cmd}")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("action", choices=["breakdown", "door", "repair", "duplicate", "late"])
    p.add_argument("fridge", help="fridge id, e.g. F03")
    p.add_argument("--minutes", type=float, default=None)
    p.add_argument("--temperature", type=float, default=None,
                   help="temperature of the injected event (duplicate / late)")
    p.add_argument("--bootstrap", default=KAFKA_BOOTSTRAP)
    p.add_argument("--topic", default=TOPIC)
    args = p.parse_args()

    if args.action == "breakdown":
        write_control({"cmd": "breakdown", "fridge": args.fridge, "seconds": int((args.minutes or 10) * 60)})
        return
    if args.action == "door":
        write_control({"cmd": "door", "fridge": args.fridge, "seconds": int((args.minutes or 0.75) * 60)})
        return
    if args.action == "repair":
        write_control({"cmd": "repair", "fridge": args.fridge})
        return

    producer = make_producer(args.bootstrap)
    if args.action == "duplicate":
        temp = args.temperature if args.temperature is not None else 5.0
        event = make_event(args.fridge, temp, 48.0, seq=-1)
        send(producer, args.topic, event)
        send(producer, args.topic, event)  # exactly the same message, same event_id
        print(f"sent the same event twice: event_id={event['event_id']}")
        print("expected: one document in 'readings', counted once in 'fridge_windows'")
    else:  # late
        minutes = args.minutes if args.minutes is not None else 10
        temp = args.temperature if args.temperature is not None else 15.0
        event_time = datetime.now(timezone.utc) - timedelta(minutes=minutes)
        event = make_event(args.fridge, temp, 48.0, seq=-1, event_time=event_time)
        send(producer, args.topic, event)
        print(f"sent an event {minutes} min late: {json.dumps(event)}")
        if minutes > 2:
            print("expected: older than the 2-minute watermark -> dropped by Spark; "
                  "'late rows dropped' goes up on the dashboard, the windows do not change")
        else:
            print("expected: within the 2-minute watermark -> the windows that contain it are corrected")
    producer.flush(10)


if __name__ == "__main__":
    main()
