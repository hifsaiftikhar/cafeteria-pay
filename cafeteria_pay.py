"""
CafeteriaPay - Real-Time Payment Queue Processing System

"""

import threading
import time
import random
import queue
from datetime import datetime
from dataclasses import dataclass, field
from enum import Enum
from typing import List, Dict
import sys

# ==================== CONFIGURATION ====================
NUM_STUDENTS = 20
NUM_PRODUCERS = 3       # POS counters
NUM_CONSUMERS = 2       # Workers
QUEUE_SIZE = 10         # Bounded queue capacity
SIMULATION_TIME = 30    # Run simulation for N seconds
INITIAL_BALANCE_MIN = 100.0
INITIAL_BALANCE_MAX = 500.0
PAYMENT_AMOUNT_MIN = 5.0
PAYMENT_AMOUNT_MAX = 50.0
PRODUCER_INTERVAL_MIN = 0.5
PRODUCER_INTERVAL_MAX = 2.0
CONSUMER_PROCESS_MIN = 0.1
CONSUMER_PROCESS_MAX = 0.5
RUSH_PRIORITY_WEIGHT = 0.3
NORMAL_PRIORITY_WEIGHT = 0.7

# ==================== SIMPLE ANSI COLORS (No External Dependencies) ====================
class Colors:
    """Simple ANSI color codes for terminal output"""
    RED = '\033[91m'
    GREEN = '\033[92m'
    YELLOW = '\033[93m'
    BLUE = '\033[94m'
    MAGENTA = '\033[95m'
    CYAN = '\033[96m'
    WHITE = '\033[97m'
    RESET = '\033[0m'
    BOLD = '\033[1m'
    UNDERLINE = '\033[4m'

# ==================== ENUMS AND DATA CLASSES ====================
class Priority(Enum):
    RUSH = "Rush"
    NORMAL = "Normal"

@dataclass(order=True)
class PaymentRequest:
    """Represents a payment request from a POS counter"""
    priority: Priority
    timestamp: datetime = field(default_factory=datetime.now, compare=False)
    request_id: int = field(default=0, compare=False)
    student_id: int = field(default=0, compare=False)
    payment_amount: float = field(default=0.0, compare=False)

    def __str__(self):
        return (f"Req#{self.request_id:04d} | Student:{self.student_id:03d} | "
                f"Amount:${self.payment_amount:.2f} | {self.priority.value} | "
                f"Time:{self.timestamp.strftime('%H:%M:%S')}")

class StudentAccount:
    """Represents a student's wallet account with synchronization lock"""
    def __init__(self, student_id: int, initial_balance: float = 1000.0):
        self.student_id = student_id
        self.balance = initial_balance
        self.lock = threading.Lock()
        self.successful_payments = 0
        self.failed_payments = 0

    def process_payment(self, amount: float) -> bool:
        """Safely deduct amount from balance with lock"""
        with self.lock:
            if self.balance >= amount:
                self.balance -= amount
                self.successful_payments += 1
                return True
            else:
                self.failed_payments += 1
                return False

    def __str__(self):
        return f"Student {self.student_id:03d}: Balance=${self.balance:.2f}"

# ==================== BOUNDED QUEUE MANAGER ====================
class BoundedQueueManager:
    """Manages the bounded queue with priority scheduling"""

    def __init__(self, max_size: int = QUEUE_SIZE):
        self.max_size = max_size
        self.rush_queue = queue.Queue(maxsize=max_size // 2)
        self.normal_queue = queue.Queue(maxsize=max_size // 2)
        self.total_requests_produced = 0
        self.total_requests_consumed = 0
        self.successful_payments = 0
        self.failed_payments = 0
        self.queue_lock = threading.Lock()
        self.rush_counter = 0  # Counter for Rush priority scheduling

        # Semaphores for synchronization
        self.rush_slots = threading.Semaphore(max_size // 2)
        self.normal_slots = threading.Semaphore(max_size // 2)
        self.rush_items = threading.Semaphore(0)
        self.normal_items = threading.Semaphore(0)

    def add_request(self, request: PaymentRequest) -> bool:
        """Add a request to appropriate queue (blocks if queue is full)"""
        try:
            if request.priority == Priority.RUSH:
                if self.rush_slots.acquire(timeout=2):
                    self.rush_queue.put(request, timeout=2)
                    self.rush_items.release()
                    with self.queue_lock:
                        self.total_requests_produced += 1
                    return True
            else:
                if self.normal_slots.acquire(timeout=2):
                    self.normal_queue.put(request, timeout=2)
                    self.normal_items.release()
                    with self.queue_lock:
                        self.total_requests_produced += 1
                    return True
        except Exception:
            return False
        return False

    def get_request(self, stop_event: threading.Event):
        """Get next request according to scheduling policy (blocks if queue is empty)"""
        while True:
            # FIX: Exit cleanly when simulation is stopping
            if stop_event.is_set():
                return None

            # Implement scheduling policy: 2 Rush, then 1 Normal
            if self.rush_counter < 2:
                # Try to get Rush request
                if self.rush_items.acquire(timeout=0.1):
                    request = self.rush_queue.get(timeout=0.1)
                    self.rush_slots.release()
                    self.rush_counter += 1
                    return request
                elif self.normal_items.acquire(timeout=0.1):
                    # No rush requests, take normal
                    request = self.normal_queue.get(timeout=0.1)
                    self.normal_slots.release()
                    self.rush_counter = 0  # Reset counter
                    return request
            else:
                # Process Normal request after 2 Rush
                if self.normal_items.acquire(timeout=0.1):
                    request = self.normal_queue.get(timeout=0.1)
                    self.normal_slots.release()
                    self.rush_counter = 0  # Reset counter
                    return request
                elif self.rush_items.acquire(timeout=0.1):
                    # No normal requests, continue with rush
                    request = self.rush_queue.get(timeout=0.1)
                    self.rush_slots.release()
                    self.rush_counter = 1  # Continue counting
                    return request

    def get_stats(self) -> Dict:
        """Get current queue statistics"""
        with self.queue_lock:
            return {
                'rush_queue_size': self.rush_queue.qsize(),
                'normal_queue_size': self.normal_queue.qsize(),
                'total_produced': self.total_requests_produced,
                'total_consumed': self.total_requests_consumed,
                'successful': self.successful_payments,
                'failed': self.failed_payments,
                'total_queue_size': self.rush_queue.qsize() + self.normal_queue.qsize()
            }

# ==================== PRODUCER (POS COUNTER) ====================
class Producer(threading.Thread):
    """Represents a POS counter that generates payment requests"""

    def __init__(self, producer_id: int, queue_manager: BoundedQueueManager,
                 accounts: List[StudentAccount], stop_event: threading.Event):
        super().__init__()
        self.producer_id = producer_id
        self.queue_manager = queue_manager
        self.accounts = accounts
        self.stop_event = stop_event
        self.requests_generated = 0
        self.daemon = True

    def run(self):
        """Generate payment requests at random intervals"""
        while not self.stop_event.is_set():
            try:
                time.sleep(random.uniform(PRODUCER_INTERVAL_MIN, PRODUCER_INTERVAL_MAX))

                # Generate random request
                student = random.choice(self.accounts)
                amount = random.uniform(PAYMENT_AMOUNT_MIN, PAYMENT_AMOUNT_MAX)
                priority = random.choices(
                    [Priority.RUSH, Priority.NORMAL],
                    weights=[RUSH_PRIORITY_WEIGHT, NORMAL_PRIORITY_WEIGHT]
                )[0]

                request = PaymentRequest(
                    request_id=self.requests_generated + 1,
                    student_id=student.student_id,
                    payment_amount=amount,
                    priority=priority,
                    timestamp=datetime.now()
                )

                # Add to queue (may block if queue is full)
                if self.queue_manager.add_request(request):
                    self.requests_generated += 1
                    print(f"{Colors.CYAN}[Producer-{self.producer_id}] Generated: {request}{Colors.RESET}")
                else:
                    print(f"{Colors.YELLOW}[Producer-{self.producer_id}] QUEUE FULL! Waiting...{Colors.RESET}")

            except Exception as e:
                print(f"{Colors.RED}[Producer-{self.producer_id}] Error: {e}{Colors.RESET}")

# ==================== CONSUMER (WORKER) ====================
class Consumer(threading.Thread):
    """Represents a worker that processes payment requests"""

    def __init__(self, consumer_id: int, queue_manager: BoundedQueueManager,
                 accounts: Dict[int, StudentAccount], stop_event: threading.Event):
        super().__init__()
        self.consumer_id = consumer_id
        self.queue_manager = queue_manager
        self.accounts = accounts
        self.stop_event = stop_event
        self.requests_processed = 0
        self.daemon = True

    def run(self):
        """Process payment requests from queue"""
        while not self.stop_event.is_set():
            try:
                # Get request from queue — passes stop_event so it can exit cleanly
                request = self.queue_manager.get_request(self.stop_event)

                # FIX: None is returned when stop_event is set; exit the loop
                if request is None:
                    break

                # Process the payment
                student_account = self.accounts[request.student_id]
                success = student_account.process_payment(request.payment_amount)

                with self.queue_manager.queue_lock:
                    self.queue_manager.total_requests_consumed += 1
                    if success:
                        self.queue_manager.successful_payments += 1
                        status = "SUCCESS"
                    else:
                        self.queue_manager.failed_payments += 1
                        status = "FAILED - Insufficient funds"

                self.requests_processed += 1

                # Log the processing
                if success:
                    print(f"{Colors.GREEN}[Consumer-{self.consumer_id}] ✓ Processed: {request} | {status} | New Balance: ${student_account.balance:.2f}{Colors.RESET}")
                else:
                    print(f"{Colors.RED}[Consumer-{self.consumer_id}] ✗ Processed: {request} | {status} | Balance: ${student_account.balance:.2f}{Colors.RESET}")

                time.sleep(random.uniform(CONSUMER_PROCESS_MIN, CONSUMER_PROCESS_MAX))

            except queue.Empty:
                time.sleep(0.1)
            except Exception as e:
                print(f"{Colors.RED}[Consumer-{self.consumer_id}] Error: {e}{Colors.RESET}")

# ==================== MONITOR ====================
class Monitor(threading.Thread):
    """Displays real-time statistics"""

    def __init__(self, queue_manager: BoundedQueueManager,
                 accounts: Dict[int, StudentAccount], stop_event: threading.Event):
        super().__init__()
        self.queue_manager = queue_manager
        self.accounts = accounts
        self.stop_event = stop_event
        self.daemon = True

    def run(self):
        """Display statistics at regular intervals"""
        while not self.stop_event.is_set():
            time.sleep(3)  # Update every 3 seconds

            print("\n" + "="*80)
            print(f"{Colors.MAGENTA}{'='*30} REAL-TIME STATISTICS {'='*30}{Colors.RESET}")

            stats = self.queue_manager.get_stats()

            print(f"\n{Colors.YELLOW}QUEUE STATUS:{Colors.RESET}")
            print(f"  Rush Queue Size:    {stats['rush_queue_size']:2d} / {self.queue_manager.max_size // 2} {'■' * stats['rush_queue_size']}")
            print(f"  Normal Queue Size:  {stats['normal_queue_size']:2d} / {self.queue_manager.max_size // 2} {'■' * stats['normal_queue_size']}")
            print(f"  Total Queue Size:   {stats['total_queue_size']:2d} / {self.queue_manager.max_size} {'█' * stats['total_queue_size']}")

            print(f"\n{Colors.YELLOW}THROUGHPUT:{Colors.RESET}")
            print(f"  Total Produced:     {stats['total_produced']}")
            print(f"  Total Consumed:     {stats['total_consumed']}")
            print(f"  Pending:            {stats['total_produced'] - stats['total_consumed']}")

            print(f"\n{Colors.YELLOW}PAYMENT RESULTS:{Colors.RESET}")
            print(f"  Successful:         {stats['successful']} {Colors.GREEN}✓{Colors.RESET}")
            print(f"  Failed:             {stats['failed']} {Colors.RED}✗{Colors.RESET}")
            total_processed = stats['successful'] + stats['failed']
            if total_processed > 0:
                success_rate = (stats['successful'] / total_processed) * 100
                print(f"  Success Rate:       {success_rate:.1f}%")

            print(f"\n{Colors.YELLOW}SAMPLE ACCOUNT BALANCES:{Colors.RESET}")
            sample_accounts = list(self.accounts.values())[:5]
            for account in sample_accounts:
                print(f"  {account}")

            print(f"\n{Colors.YELLOW}SYSTEM STATUS:{Colors.RESET}")
            if stats['total_queue_size'] >= self.queue_manager.max_size:
                print(f"  {Colors.RED}⚠️  QUEUE FULL - Producers are blocked{Colors.RESET}")
            elif stats['total_queue_size'] == 0:
                print(f"  {Colors.BLUE}⏳ QUEUE EMPTY - Consumers are waiting{Colors.RESET}")
            else:
                print(f"  {Colors.GREEN}✅ System running normally{Colors.RESET}")

            print("="*80 + "\n")

# ==================== MAIN SIMULATION ====================
def run_simulation():
    """Main simulation function"""
    print(f"{Colors.MAGENTA}{'='*80}{Colors.RESET}")
    print(f"{Colors.MAGENTA}{' '*25}CAFETERIA PAY SIMULATION{' '*25}{Colors.RESET}")
    print(f"{Colors.MAGENTA}{' '*20}Real-Time Payment Queue Processing{' '*20}{Colors.RESET}")
    print(f"{Colors.MAGENTA}{'='*80}{Colors.RESET}\n")

    stop_event = threading.Event()

    # Create student accounts
    print(f"{Colors.GREEN}Creating {NUM_STUDENTS} student accounts...{Colors.RESET}")
    accounts = {}
    for i in range(1, NUM_STUDENTS + 1):
        initial_balance = random.uniform(INITIAL_BALANCE_MIN, INITIAL_BALANCE_MAX)
        accounts[i] = StudentAccount(i, initial_balance)
        print(f"  Created: Student {i:03d} with ${initial_balance:.2f}")

    # Create queue manager
    print(f"\n{Colors.GREEN}Initializing Bounded Queue (Capacity: {QUEUE_SIZE})...{Colors.RESET}")
    queue_manager = BoundedQueueManager(QUEUE_SIZE)

    # Create producers (POS counters)
    print(f"{Colors.GREEN}Starting {NUM_PRODUCERS} POS counters (Producers)...{Colors.RESET}")
    producers = []
    for i in range(NUM_PRODUCERS):
        producer = Producer(i + 1, queue_manager, list(accounts.values()), stop_event)
        producers.append(producer)
        producer.start()
        print(f"  Started: Producer-{i+1}")

    # Create consumers (Workers)
    print(f"{Colors.GREEN}Starting {NUM_CONSUMERS} workers (Consumers)...{Colors.RESET}")
    consumers = []
    for i in range(NUM_CONSUMERS):
        consumer = Consumer(i + 1, queue_manager, accounts, stop_event)
        consumers.append(consumer)
        consumer.start()
        print(f"  Started: Consumer-{i+1}")

    # Create and start monitor
    print(f"\n{Colors.GREEN}Starting System Monitor...{Colors.RESET}")
    monitor = Monitor(queue_manager, accounts, stop_event)
    monitor.start()

    print(f"\n{Colors.GREEN}{'='*80}{Colors.RESET}")
    print(f"{Colors.GREEN}Simulation running for {SIMULATION_TIME} seconds...{Colors.RESET}")
    print(f"{Colors.GREEN}{'='*80}{Colors.RESET}\n")

    time.sleep(SIMULATION_TIME)

    # Stop all threads
    print(f"\n{Colors.YELLOW}Stopping simulation...{Colors.RESET}")
    stop_event.set()

    for producer in producers:
        producer.join(timeout=1)
    for consumer in consumers:
        consumer.join(timeout=1)

    # Display final statistics
    print(f"\n{Colors.MAGENTA}{'='*80}{Colors.RESET}")
    print(f"{Colors.MAGENTA}{' '*30}FINAL STATISTICS{' '*30}{Colors.RESET}")
    print(f"{Colors.MAGENTA}{'='*80}{Colors.RESET}")

    stats = queue_manager.get_stats()

    print(f"\n{Colors.CYAN}PRODUCTION SUMMARY:{Colors.RESET}")
    for i, producer in enumerate(producers, 1):
        print(f"  Producer-{i}: Generated {producer.requests_generated} requests")

    print(f"\n{Colors.CYAN}CONSUMPTION SUMMARY:{Colors.RESET}")
    for i, consumer in enumerate(consumers, 1):
        print(f"  Consumer-{i}: Processed {consumer.requests_processed} requests")

    print(f"\n{Colors.CYAN}QUEUE SUMMARY:{Colors.RESET}")
    print(f"  Total Requests Produced:  {stats['total_produced']}")
    print(f"  Total Requests Consumed:  {stats['total_consumed']}")
    print(f"  Successful Payments:      {stats['successful']}")
    print(f"  Failed Payments:          {stats['failed']}")

    if stats['total_produced'] > 0:
        consumption_rate = (stats['total_consumed'] / stats['total_produced']) * 100
        print(f"  Consumption Rate:        {consumption_rate:.1f}%")

    print(f"\n{Colors.CYAN}ACCOUNT STATUS:{Colors.RESET}")
    total_balance = sum(acc.balance for acc in accounts.values())
    print(f"  Total System Balance:    ${total_balance:.2f}")

    print(f"\n{Colors.CYAN}TOP 5 LOWEST BALANCES:{Colors.RESET}")
    sorted_accounts = sorted(accounts.values(), key=lambda x: x.balance)
    for account in sorted_accounts[:5]:
        print(f"  {account}")

    print(f"\n{Colors.GREEN}Simulation completed successfully!{Colors.RESET}")
    print(f"{Colors.MAGENTA}{'='*80}{Colors.RESET}")

# ==================== ENTRY POINT ====================
if __name__ == "__main__":
    print("Welcome to CafeteriaPay Simulation System")
    print("=" * 50)
    print("\nSystem Configuration:")
    print(f"  - {NUM_STUDENTS} Student Accounts")
    print(f"  - {NUM_PRODUCERS} POS Counters (Producers)")
    print(f"  - {NUM_CONSUMERS} Workers (Consumers)")
    print(f"  - Bounded Queue (Capacity: {QUEUE_SIZE})")
    print(f"  - Simulation Time: {SIMULATION_TIME} seconds")
    print("\n" + "=" * 50)
    print("\nStarting simulation in 3 seconds...")
    time.sleep(3)

    try:
        run_simulation()
    except KeyboardInterrupt:
        print(f"\n\n{Colors.RED}Simulation interrupted by user.{Colors.RESET}")
        sys.exit(0)
    except Exception as e:
        print(f"\n{Colors.RED}Error during simulation: {e}{Colors.RESET}")
        sys.exit(1)
