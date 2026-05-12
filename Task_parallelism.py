import threading
import time
import queue
from datetime import datetime
from typing import List, Dict, Any

# ==================== SHARED RESOURCES & SYNCHRONIZATION ====================
class TaskManager:
    """
    Mengelola shared resources dengan thread-safe operations.
    Menunjukkan synchronization primitives untuk task parallelism.
    """
    def __init__(self):
        self.lock = threading.Lock()  # Proteksi akses ke shared data
        self.task_results = {}  # Simpan hasil dari setiap task
        self.task_status = {}   # Track status setiap task
        self.event = threading.Event()  # Signaling antar thread
        
    def update_status(self, task_name: str, status: str, data: Dict[str, Any] = None):
        """Update status task dengan thread-safe access"""
        with self.lock:
            self.task_status[task_name] = {
                'status': status,
                'timestamp': datetime.now().strftime('%H:%M:%S'),
                'data': data or {}
            }
            print(f"[{datetime.now().strftime('%H:%M:%S')}] {task_name}: {status}")
    
    def get_results(self) -> Dict:
        """Ambil hasil dengan thread-safe access"""
        with self.lock:
            return self.task_results.copy()

# ==================== INDEPENDENT TASKS WITH DIFFERENT PROCESSING ====================

def fetch_user_data(task_manager: TaskManager, user_ids: List[int], result_queue: queue.Queue):
    """
    Task 1: Fetch data dari multiple users (I/O-bound operation)
    Simulasi: Mengambil data dari database dengan latency berbeda
    """
    task_name = "FETCH_USER_DATA"
    task_manager.update_status(task_name, "STARTED")
    
    fetched_users = []
    for user_id in user_ids:
        # Simulasi network delay untuk setiap user
        delay = 0.5 + (user_id % 3) * 0.3  # Varied latency
        time.sleep(delay)
        
        user_data = {
            'id': user_id,
            'name': f'User_{user_id}',
            'email': f'user{user_id}@example.com',
            'fetch_time': datetime.now().strftime('%H:%M:%S')
        }
        fetched_users.append(user_data)
        print(f"  ✓ Fetched user {user_id}: {user_data['name']}")
    
    task_manager.update_status(task_name, "COMPLETED", {'count': len(fetched_users)})
    result_queue.put((task_name, fetched_users))


def process_analytics(task_manager: TaskManager, duration: int, result_queue: queue.Queue):
    """
    Task 2: Process analytics data dengan heavy computation
    Simulasi: Melakukan calculations dan aggregations
    """
    task_name = "PROCESS_ANALYTICS"
    task_manager.update_status(task_name, "STARTED")
    
    analytics_data = {
        'session_count': 0,
        'avg_response_time': 0,
        'peak_load': 0
    }
    
    # Simulasi processing time
    start_time = time.time()
    iterations = 0
    while (time.time() - start_time) < duration:
        # CPU-intensive work
        _ = sum([i**2 for i in range(10000)])
        analytics_data['session_count'] += 1
        iterations += 1
        
        if iterations % 3 == 0:
            print(f"  ⚙ Analytics processing... iterations: {iterations}")
    
    analytics_data['avg_response_time'] = duration / (iterations or 1)
    analytics_data['peak_load'] = iterations
    
    task_manager.update_status(task_name, "COMPLETED", 
                              {'iterations': iterations, 'duration': duration})
    result_queue.put((task_name, analytics_data))


def generate_reports(task_manager: TaskManager, report_types: List[str], result_queue: queue.Queue):
    """
    Task 3: Generate multiple report types dengan file I/O
    Simulasi: Membuat reports dengan format berbeda (CSV, JSON, PDF)
    """
    task_name = "GENERATE_REPORTS"
    task_manager.update_status(task_name, "STARTED")
    
    generated_reports = []
    
    for report_type in report_types:
        # Simulasi berbeda processing time untuk berbeda report type
        processing_time = {'csv': 0.8, 'json': 1.2, 'pdf': 1.5}.get(report_type, 1.0)
        time.sleep(processing_time)
        
        report = {
            'type': report_type.upper(),
            'filename': f'report_{report_type}_{datetime.now().strftime("%Y%m%d_%H%M%S")}',
            'size_mb': round(0.5 + (hash(report_type) % 5) * 0.1, 2),
            'generated_at': datetime.now().strftime('%H:%M:%S')
        }
        generated_reports.append(report)
        print(f"  📄 Generated {report_type.upper()} report: {report['filename']}")
    
    task_manager.update_status(task_name, "COMPLETED", {'count': len(generated_reports)})
    result_queue.put((task_name, generated_reports))


def synchronize_database(task_manager: TaskManager, sync_batches: int, result_queue: queue.Queue):
    """
    Task 4: Synchronize database dengan batch processing
    Simulasi: Update data ke database dalam multiple batches
    """
    task_name = "SYNC_DATABASE"
    task_manager.update_status(task_name, "STARTED")
    
    sync_info = {
        'batches_processed': 0,
        'records_synced': 0,
        'errors': 0
    }
    
    for batch in range(sync_batches):
        # Simulasi batch processing
        batch_size = (batch + 1) * 100
        time.sleep(0.6)  # Simulasi database latency
        
        sync_info['batches_processed'] += 1
        sync_info['records_synced'] += batch_size
        
        # Simulasi occasional error (5% chance)
        if (batch + 1) % 11 == 0:
            sync_info['errors'] += 1
            print(f"  ⚠ Batch {batch+1}: Retry sync... (Error: {sync_info['errors']})")
        else:
            print(f"  ✓ Batch {batch+1}: Synced {batch_size} records")
    
    task_manager.update_status(task_name, "COMPLETED", 
                              {'total_records': sync_info['records_synced']})
    result_queue.put((task_name, sync_info))


# ==================== MAIN EXECUTION WITH TASK PARALLELISM ====================

if __name__ == "__main__":
    print("=" * 70)
    print("ADVANCED TASK PARALLELISM DEMONSTRATION")
    print("NRP: Ganjil - Task Parallelism (Uneven NRP)")
    print(f"Start Time: {datetime.now().strftime('%H:%M:%S')}")
    print("=" * 70)
    print("\nTask Description:")
    print("  • Task 1: Fetch User Data        (I/O Bound - Network Operations)")
    print("  • Task 2: Process Analytics      (CPU Bound - Heavy Computation)")
    print("  • Task 3: Generate Reports       (I/O Bound - File Operations)")
    print("  • Task 4: Synchronize Database   (I/O Bound - Database Operations)")
    print("\nAll tasks execute INDEPENDENTLY and CONCURRENTLY (True Parallelism)")
    print("-" * 70 + "\n")
    
    # Initialize task manager dan result queue
    task_manager = TaskManager()
    result_queue = queue.Queue()
    
    # Tentukan parameters untuk setiap task
    user_ids = [101, 102, 103, 104, 105]
    report_types = ['csv', 'json', 'pdf']
    sync_batches = 5
    analytics_duration = 2
    
    # Create threads untuk setiap INDEPENDENT TASK
    threads = [
        threading.Thread(
            target=fetch_user_data,
            args=(task_manager, user_ids, result_queue),
            name="Worker-1-FetchData"
        ),
        threading.Thread(
            target=process_analytics,
            args=(task_manager, analytics_duration, result_queue),
            name="Worker-2-Analytics"
        ),
        threading.Thread(
            target=generate_reports,
            args=(task_manager, report_types, result_queue),
            name="Worker-3-Reports"
        ),
        threading.Thread(
            target=synchronize_database,
            args=(task_manager, sync_batches, result_queue),
            name="Worker-4-Database"
        ),
    ]
    
    # Start semua threads secara bersamaan (PARALLEL EXECUTION)
    print("[EXECUTION PHASE] Starting all tasks in parallel...\n")
    start_time = time.time()
    
    for thread in threads:
        thread.start()
    
    # Wait untuk semua threads selesai
    for thread in threads:
        thread.join()
    
    elapsed_time = time.time() - start_time
    
    # ==================== HASIL & ANALISIS ====================
    print("\n" + "=" * 70)
    print("EXECUTION SUMMARY")
    print("=" * 70)
    
    # Collect results dari queue
    all_results = {}
    while not result_queue.empty():
        task_name, result = result_queue.get()
        all_results[task_name] = result
    
    # Display final status
    print("\n[FINAL STATUS]")
    with task_manager.lock:
        for task_name, status_info in task_manager.task_status.items():
            print(f"  • {task_name}: {status_info['status']} ({status_info['timestamp']})")
            if status_info['data']:
                for key, value in status_info['data'].items():
                    print(f"      └─ {key}: {value}")
    
    print(f"\n[PERFORMANCE METRICS]")
    print(f"  • Total Execution Time: {elapsed_time:.2f} seconds")
    print(f"  • Tasks Completed: {len(all_results)}")
    print(f"  • End Time: {datetime.now().strftime('%H:%M:%S')}")
    
    print("\n[KEY INSIGHTS - TASK PARALLELISM]")
    print("  ✓ Different tasks execute concurrently (tidak bergantung satu sama lain)")
    print("  ✓ CPU dan I/O operations dapat berjalan bersamaan")
    print("  ✓ Thread synchronization mencegah race conditions pada shared resources")
    print("  ✓ Task queue pattern memungkinkan hasil aggregation dari multiple tasks")
    print("  ✓ Event-driven synchronization dan locks menjamin data consistency")
    
    print("\n" + "=" * 70)