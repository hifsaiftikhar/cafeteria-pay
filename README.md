# Cafeteria-Pay — Real-Time Payment Queue Processing System

A multithreaded simulation of a university cafeteria's payment infrastructure, built to demonstrate core Operating Systems concepts: the Producer-Consumer problem, semaphore-based synchronization, mutex locks, priority scheduling, and graceful thread shutdown.

---

## Overview

University cafeterias process dozens of payments simultaneously from multiple POS counters. This simulation models that environment:

- **3 POS counters** (Producers) generate payment requests concurrently
- **2 Workers** (Consumers) process those requests from a shared bounded queue
- Requests are classified as **Rush** or **Normal** priority
- A **2:1 scheduling policy** ensures Rush requests are served first without starving Normal ones
- Each student's account is protected by a **mutex lock** to prevent race conditions

---

## OS Concepts Demonstrated

| Concept | Implementation |
|---|---|
| Producer-Consumer Problem | `Producer` and `Consumer` threads sharing a `BoundedQueueManager` |
| Semaphores | `threading.Semaphore` controls slots and items in each sub-queue |
| Mutex / Critical Section | `threading.Lock` on `StudentAccount.process_payment()` and queue stats |
| Priority Scheduling | 2 Rush → 1 Normal round-robin policy in `get_request()` |
| Bounded Buffer | Separate Rush and Normal queues, each capped at `QUEUE_SIZE // 2` |
| Daemon Threads | All worker threads are daemon threads, cleaned up on main exit |
| Graceful Shutdown | `threading.Event` (`stop_event`) signals all threads to exit cleanly |

---

## Project Structure

```
cafeteria-pay/
├── cafeteria_pay.py   ← Full simulation (single file, no external dependencies)
└── README.md
```

---

## How to Run

Python 3.7+ required. No external libraries needed — standard library only.

```bash
python cafeteria_pay.py
```

The simulation runs for 30 seconds, then prints a final statistics report.

To stop early: `Ctrl+C` — the `KeyboardInterrupt` handler exits cleanly.

---

## Configuration

All parameters are defined as constants at the top of `cafeteria_pay.py` — easy to find and change:

```python
NUM_STUDENTS         = 20     # Number of student wallet accounts
NUM_PRODUCERS        = 3      # POS counter threads
NUM_CONSUMERS        = 2      # Worker threads
QUEUE_SIZE           = 10     # Total bounded queue capacity
SIMULATION_TIME      = 30     # Duration in seconds

INITIAL_BALANCE_MIN  = 100.0  # Student starting balance range
INITIAL_BALANCE_MAX  = 500.0
PAYMENT_AMOUNT_MIN   = 5.0    # Payment request amount range
PAYMENT_AMOUNT_MAX   = 50.0
RUSH_PRIORITY_WEIGHT = 0.3    # 30% of requests are Rush priority
```

---

## Sample Output

```
================================================================================
                         CAFETERIA PAY SIMULATION
                    Real-Time Payment Queue Processing
================================================================================

[Producer-1] Generated: Req#0001 | Student:007 | Amount:$23.45 | Rush | Time:14:32:01
[Producer-2] Generated: Req#0001 | Student:014 | Amount:$11.20 | Normal | Time:14:32:01
[Consumer-1] ✓ Processed: Req#0001 | SUCCESS | New Balance: $341.55
[Consumer-2] ✓ Processed: Req#0001 | SUCCESS | New Balance: $228.80

============================== REAL-TIME STATISTICS ==============================

QUEUE STATUS:
  Rush Queue Size:     2 / 5  ■■
  Normal Queue Size:   3 / 5  ■■■
  Total Queue Size:    5 / 10 █████

THROUGHPUT:
  Total Produced:     18
  Total Consumed:     13
  Pending:             5

PAYMENT RESULTS:
  Successful:         11 ✓
  Failed:              2 ✗
  Success Rate:       84.6%
```

---

## Design Decisions

**Train/test separation of queues** — Rush and Normal requests live in separate sub-queues rather than a single mixed queue. This makes the scheduling policy explicit and avoids having to scan the queue for priority ordering.

**Semaphore pairs per sub-queue** — Each sub-queue has a `slots` semaphore (counts empty spaces) and an `items` semaphore (counts waiting requests). This is the classic bounded-buffer solution: producers block on `slots`, consumers block on `items`.

**Per-account locks rather than a global lock** — Using one lock per `StudentAccount` instead of a single global lock means two workers processing payments for different students never block each other. Contention only occurs when two threads touch the *same* student simultaneously.

**`stop_event` passed into `get_request()`** — When the simulation ends, consumers could get stuck in the `while True` scheduling loop waiting for items that will never arrive. Checking `stop_event` at the top of every iteration and returning `None` lets them exit immediately, avoiding a hang on `thread.join()`.

---

## Tech Stack

- Python 3.7+
- `threading` — Thread, Lock, Semaphore, Event
- `queue` — Queue (bounded FIFO)
- `dataclasses`, `enum` — Data modelling
- No external dependencies

---

## Author

**Hifsa Iftikhar**
GitHub: [@hifsaiftikhar](https://github.com/hifsaiftikhar)
