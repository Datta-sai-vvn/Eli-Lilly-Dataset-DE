"""
Replay the frozen streaming feed as a live real-time stream.

Reads streaming/stream_events.ndjson and emits one record at a time, re-stamped
with the CURRENT timestamp, so any downstream consumer sees a live feed. Data
freshness is simulated; the streaming mechanics are real.

Dependency-free (Python stdlib only) so friends on AWS, Azure and GCP can all
run it unchanged. Default sink is stdout -- pipe it wherever you need:

  # watch it
  python replay_producer.py --interval-min 5 --interval-max 10

  # Azure  -> Event Hubs   : pip install azure-eventhub, adapt to send_batch()
  # AWS    -> Kinesis      : python replay_producer.py | your_kinesis_put.py
  # GCP    -> Pub/Sub      : python replay_producer.py | your_pubsub_publish.py

Each cloud's SDK is a ~10-line wrapper around this stdout stream; keeping the
core sink-agnostic is what makes the dataset identical across all three.
"""

import sys
import json
import time
import random
import argparse
from datetime import datetime, timezone


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--file", default="stream_events.ndjson")
    ap.add_argument("--interval-min", type=float, default=5.0)
    ap.add_argument("--interval-max", type=float, default=10.0)
    ap.add_argument("--loop", action="store_true",
                    help="restart from the top when the feed is exhausted")
    ap.add_argument("--restamp", action="store_true", default=True,
                    help="overwrite event_time with 'now' (default on)")
    args = ap.parse_args()

    def emit_pass():
        with open(args.file) as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                rec = json.loads(line)
                if args.restamp:
                    rec["event_time"] = datetime.now(timezone.utc).isoformat()
                sys.stdout.write(json.dumps(rec) + "\n")
                sys.stdout.flush()
                time.sleep(random.uniform(args.interval_min, args.interval_max))

    try:
        while True:
            emit_pass()
            if not args.loop:
                break
    except KeyboardInterrupt:
        sys.stderr.write("\nstopped\n")


if __name__ == "__main__":
    main()
