import json
import sys
import time
from typing import Dict, Any, Optional
import os
import threading
from datetime import datetime, timezone

# NOTE: This script requires the 'confluent-kafka' library to be installed:
# pip install confluent-kafka
try:
    from confluent_kafka import Producer, KafkaException
except ImportError:
    print("FATAL ERROR: confluent_kafka library not found.", file=sys.stderr)
    print("Please install it using: pip install confluent-kafka", file=sys.stderr)
    sys.exit(1)

# --- GLOBAL CONFIGURATION ---
COMPANY = "Juxtum"
SERVER_NAME = "DESKTOP-GHT0Q6P"

# Kafka Broker Configuration. 
KAFKA_BROKERS: str = sys.argv[1]

# Topic prefix. The final topic will be KAFKA_TOPIC_PREFIX_category (e.g., juxtum_engine_events)
KAFKA_TOPIC_PREFIX = "juxtum_engine_"

# Time delay between checking the log file for new data (in seconds)
SLEEP_SECONDS = 1

# Global Kafka Producer instance (confluent-kafka Producer is thread-safe for produce calls)
PRODUCER: Optional[Producer] = None

# Set max number of log files to read
MAX_LOG_FILES = sys.argv[2]

# Device Name Mapping (Source -> Target)
DEVICE_MAP = {
    "SIMULATOR_VMC-01": "FANUC_30i",
    "SIMULATOR_VMC-02": "FANUC_0i",
    "SIMULATOR_VMC-03": "Siemens_840D",
    "SIMULATOR_VMC-04": "Siemens_Sinumerik_One",
    "SIMULATOR_VMC-05": "DMU_50",
    "SIMULATOR_VMC-06": "Haas_Mill",
    "SIMULATOR_VMC-07": "Mazak_Lathe",
    "SIMULATOR_VMC-08": "DMU_80_eVo",
    "SIMULATOR_VMC-09": "Siemens_S7",
    "SIMULATOR_VMC-10": "Allen_Bradley_PLC",
    "SIMULATOR_VMC-11": "Mitsubishi_EDM",
    "SIMULATOR_VMC-12": "United_Grinding",
    "SIMULATOR_VMC-13": "Trumpf_Laser",
    "SIMULATOR_VMC-14": "FANUC_SIMULATOR13",
    "SIMULATOR_VMC-15": "FANUC_SIMULATOR14",
    "SIMULATOR_VMC-16": "FANUC_SIMULATOR15",
    "SIMULATOR_VMC-17": "FANUC_SIMULATOR16",
    "SIMULATOR_VMC-18": "FANUC_SIMULATOR17",
    "SIMULATOR_VMC-19": "FANUC_SIMULATOR18",
    "SIMULATOR_VMC-20": "FANUC_SIMULATOR19",
    "SIMULATOR_VMC-21": "FANUC_SIMULATOR20",
    "SIMULATOR_VMC-22": "FANUC_SIMULATOR21",
    "SIMULATOR_VMC-23": "FANUC_SIMULATOR22",
    "SIMULATOR_VMC-24": "FANUC_SIMULATOR23",
    "SIMULATOR_VMC-25": "FANUC_SIMULATOR24",
    "SIMULATOR_VMC-26": "FANUC_SIMULATOR25",
    "SIMULATOR_VMC-27": "FANUC_SIMULATOR26",
    "SIMULATOR_VMC-28": "FANUC_SIMULATOR27",
    "SIMULATOR_VMC-29": "FANUC_SIMULATOR28",
    "SIMULATOR_VMC-30": "FANUC_SIMULATOR29",
    "SIMULATOR_VMC-31": "FANUC_SIMULATOR30",
    "SIMULATOR_VMC-32": "FANUC_SIMULATOR31",
    "SIMULATOR_VMC-33": "FANUC_SIMULATOR32",
    "SIMULATOR_VMC-34": "FANUC_SIMULATOR33",
    "SIMULATOR_VMC-35": "FANUC_SIMULATOR34",
    "SIMULATOR_VMC-36": "FANUC_SIMULATOR35",
    "SIMULATOR_VMC-37": "FANUC_SIMULATOR36",
    "SIMULATOR_VMC-38": "FANUC_SIMULATOR37",
    "SIMULATOR_VMC-39": "FANUC_SIMULATOR38",
    "SIMULATOR_VMC-40": "FANUC_SIMULATOR39",
    "SIMULATOR_VMC-41": "FANUC_SIMULATOR40",
    "SIMULATOR_VMC-42": "FANUC_SIMULATOR41",
    "SIMULATOR_VMC-43": "FANUC_SIMULATOR42",
    "SIMULATOR_VMC-44": "FANUC_SIMULATOR43",
    "SIMULATOR_VMC-45": "FANUC_SIMULATOR44",
    "SIMULATOR_VMC-46": "FANUC_SIMULATOR45",
    "SIMULATOR_VMC-47": "FANUC_SIMULATOR46",
    "SIMULATOR_VMC-48": "FANUC_SIMULATOR47",
    "SIMULATOR_VMC-49": "FANUC_SIMULATOR48",
    "SIMULATOR_VMC-50": "FANUC_SIMULATOR49",
    "SIMULATOR_VMC-51": "FANUC_SIMULATOR50",
    "SIMULATOR_VMC-52": "FANUC_SIMULATOR51",
    "SIMULATOR_VMC-53": "FANUC_SIMULATOR52",
    "SIMULATOR_VMC-54": "FANUC_SIMULATOR53",
    "SIMULATOR_VMC-55": "FANUC_SIMULATOR54",
    "SIMULATOR_VMC-56": "FANUC_SIMULATOR55",
    "SIMULATOR_VMC-57": "FANUC_SIMULATOR56",
    "SIMULATOR_VMC-58": "FANUC_SIMULATOR57",
    "SIMULATOR_VMC-59": "FANUC_SIMULATOR58",
    "SIMULATOR_VMC-60": "FANUC_SIMULATOR59",
    "SIMULATOR_VMC-61": "FANUC_SIMULATOR60",
    "SIMULATOR_VMC-62": "FANUC_SIMULATOR61",
    "SIMULATOR_VMC-63": "FANUC_SIMULATOR62",
    "SIMULATOR_VMC-64": "FANUC_SIMULATOR63",
    "SIMULATOR_VMC-65": "FANUC_SIMULATOR64",
    "SIMULATOR_VMC-66": "FANUC_SIMULATOR65",
    "SIMULATOR_VMC-67": "FANUC_SIMULATOR66",
    "SIMULATOR_VMC-68": "FANUC_SIMULATOR67",
    "SIMULATOR_VMC-69": "FANUC_SIMULATOR68",
    "SIMULATOR_VMC-70": "FANUC_SIMULATOR69",
    "SIMULATOR_VMC-71": "FANUC_SIMULATOR70",
    "SIMULATOR_VMC-72": "FANUC_SIMULATOR71",
    "SIMULATOR_VMC-73": "FANUC_SIMULATOR72",
    "SIMULATOR_VMC-74": "FANUC_SIMULATOR73",
    "SIMULATOR_VMC-75": "FANUC_SIMULATOR74",
    # Add any other device mappings here:
    # "machine_name_in_log": "mapped_external_name"
}

# The names of the log files to be processed
LOG_FILES = [
    # Add paths to log files here
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-01.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-02.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-03.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-04.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-05.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-06.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-07.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-08.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-09.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-10.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-11.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-12.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-13.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-14.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-15.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-16.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-17.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-18.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-19.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-20.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-21.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-22.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-23.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-24.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-25.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-26.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-27.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-28.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-29.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-30.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-31.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-32.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-33.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-34.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-35.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-36.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-37.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-38.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-39.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-40.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-41.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-42.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-43.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-44.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-45.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-46.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-47.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-48.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-49.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-50.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-51.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-52.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-53.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-54.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-55.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-56.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-57.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-58.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-59.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-60.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-61.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-62.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-63.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-64.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-65.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-66.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-67.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-68.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-69.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-70.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-71.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-72.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-73.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-74.log",
    r"C:\\PythonProjects\\CNCMachineSimulator\\logs\\simulation_VMC-75.log",
]
# -----------------------------

def log_with_thread(message: str, filepath: str):
    """Prints a message with the current timestamp and the worker's context."""
    thread_name = threading.current_thread().name
    print(f"[{datetime.now().strftime("%Y-%m-%d %H:%M:%S")}] [{thread_name} | {os.path.basename(filepath)}] {message}", file=sys.stderr)


def initialize_kafka(brokers: str) -> Producer:
    """Initializes and returns the Kafka Producer."""
    print(f"[{datetime.now().strftime("%Y-%m-%d %H:%M:%S")}] Initializing Kafka Producer for brokers: {brokers}...", file=sys.stderr)
    conf = {'bootstrap.servers': brokers}
    try:
        producer = Producer(conf)
        print("Kafka Producer initialized successfully.", file=sys.stderr)
        return producer
    except KafkaException as e:
        print(f"[{datetime.now().strftime("%Y-%m-%d %H:%M:%S")}] Error initializing Kafka Producer: {e}", file=sys.stderr)
        # Re-raise the exception to be caught in __main__
        raise

def delivery_report(err, msg):
    """Called once for each message produced to indicate delivery result."""
    if err is not None:
        print(f'[{datetime.now().strftime("%Y-%m-%d %H:%M:%S")}] Message delivery failed: {err}', file=sys.stderr)
    # else:
    #     print(f'Message delivered to {msg.topic()} [{msg.partition()}]', file=sys.stderr) # Optionally log successful delivery

def send_to_kafka(timestamp: str, device_name: str, data_item: str, value: str, category: str):
    """Formats the SHDR message and sends it to Kafka using category to determine topic."""
    # PRODUCER is a global instance, and confluent-kafka's Producer is safe for concurrent produce calls.
    if not PRODUCER:
        print(f"[{datetime.now().strftime("%Y-%m-%d %H:%M:%S")}] Error: Kafka Producer is not initialized.", file=sys.stderr)
        return

    # Determine topic based on category (e.g., juxtum_engine_events, juxtum_engine_samples)
    topic = f"{KAFKA_TOPIC_PREFIX}{category.lower()}"

    if category.lower() == "heartbeat":
        # Heartbeat SHDR format: TIMESTAMP|COMPANY:SERVER_NAME|VALUE (where VALUE is TRUE)
        shdr_message = f"{timestamp}|{COMPANY}:{SERVER_NAME}|{value}"
        topic = f"{KAFKA_TOPIC_PREFIX}{category.lower()}"
    elif category.lower() == "condition":
        # Condition SHDR format: TIMESTAMP|COMPANY:SERVER_NAME:DEVICE_NAME:DATA_ITEM_ID|LEVEL|NATIVE_CODE|NATIVE_SEVERITY|QUALIFIER|MESSAGE
        level = str()
        message = str()
        index = value.find("|")
        if index == -1:
            level = value
        else:
            level = value[0:index]
            message = value[index + 1:]
        shdr_message = f"{timestamp}|{COMPANY}:{SERVER_NAME}:{device_name}:{data_item}|{level}||||{message}"
        topic = f"{KAFKA_TOPIC_PREFIX}{category.lower()}s"
    else:
        # Standard SHDR format: TIMESTAMP|COMPANY:SERVER_NAME:DEVICE_NAME:DATA_ITEM_ID|VALUE
        shdr_message = f"{timestamp}|{COMPANY}:{SERVER_NAME}:{device_name}:{data_item}|{value}"
        topic = f"{KAFKA_TOPIC_PREFIX}{category.lower()}s"

    try:
        # Use device_name as the key to ensure all data for a device goes to the same partition
        PRODUCER.produce(
            topic=topic,
            key=device_name.encode('utf-8'),
            value=shdr_message.encode('utf-8'),
            callback=delivery_report
        )
        # Poll the producer queue to check for messages that have been delivered
        # Each thread must poll periodically to process its own delivery callbacks
        PRODUCER.poll(0)
    except Exception as e:
        print(f"[{datetime.now().strftime("%Y-%m-%d %H:%M:%S")}] Error sending message to Kafka: {e}", file=sys.stderr)


def get_last_json_line(filepath: str) -> Optional[str]:
    """Reads the file backward to quickly find the last non-empty JSON line."""
    try:
        with open(filepath, 'r') as f:
            f.seek(0, 2)
            pointer = f.tell()
            buffer = ""
            while pointer >= 0:
                move_by = min(pointer, 4096)
                pointer -= move_by

                f.seek(pointer)
                chunk = f.read(move_by)

                buffer = chunk + buffer
                lines = buffer.split('\n')

                for line in reversed(lines[:-1]):
                    line = line.strip()
                    if line.startswith('{'):
                        return line

                if pointer == 0:
                    break
        return None
    except FileNotFoundError:
        return None
    except Exception as e:
        print(f"[{datetime.now().strftime("%Y-%m-%d %H:%M:%S")}] Error reading file {filepath}: {e}", file=sys.stderr)
        return None


def flatten_json_data(data_items: Dict[str, Any]) -> Dict[str, Dict[str, str]]:
    """
    Recursively flattens the complex 'data_items' JSON into a simple
    DataItem: {value, category} dictionary.
    """
    flat_data = {}

    for key, value in data_items.items():
        if isinstance(value, dict) and 'category' not in value:
            # Nested container
            nested_data = flatten_json_data(value)
            flat_data.update(nested_data)

        elif isinstance(value, dict) and 'value' in value and 'category' in value:
            # Standard DataItem
            data_item_name = str(value['id'])
            flat_data[data_item_name] = {
                'value': str(value['value']),
                # Convert to lower case for topic naming consistency
                'category': str(value['category']).lower()
            }

    return flat_data


def log_monitor_worker(filepath: str):
    """
    The main worker function executed by each thread. It initializes the
    monitoring state and runs the continuous log-tailing loop for a single file.
    """
    monitor_state: Dict[str, Any] = {}
    file_handle = None
    device_name = os.path.basename(filepath) # Temporary device name for logging until initialization

    while True:
        # --- 1. Initialization/Re-initialization ---
        if not monitor_state:
            # 1a. Wait for the file to exist
            if not os.path.exists(filepath):
                log_with_thread(f"Waiting for log file to appear...", filepath)
                time.sleep(SLEEP_SECONDS * 2)
                continue

            # 1b. Try to find last state and open file handle
            try:
                # Get the last JSON line for initial state (handles file rotation restart)
                last_line = get_last_json_line(filepath)
                if not last_line:
                    log_with_thread("No initial JSON data found. Waiting for first entry...", filepath)
                    time.sleep(SLEEP_SECONDS)
                    continue

                last_data = json.loads(last_line)
                source_device_name = last_data.get('device_name', 'default_device')
                timestamp = last_data.get('timestamp', '')

                # Apply Device Name Mapping
                device_name = DEVICE_MAP.get(source_device_name, source_device_name)
                log_with_thread(f"Mapped device name from '{source_device_name}' to '{device_name}'.", filepath)

                last_state = flatten_json_data(last_data.get('data_items', {}))

                # Open the file handle and seek to the end
                file_handle = open(filepath, 'r')
                file_handle.seek(0, 2)
                file_pointer = file_handle.tell()

                monitor_state = {
                    'filepath': filepath,
                    'device_name': device_name,
                    'last_state': last_state,
                    'current_pointer': file_pointer,
                    'is_post_reset_first_line': True,
                    # Initialize last heartbeat time to ensure one sends immediately or close to it
                    'last_heartbeat_time': time.time() - 61.0
                }

                # 1c. Send the full initial state to Kafka
                log_with_thread("--- Sending Initial State Snapshot to Kafka ---", filepath)
                for data_item, data_info in last_state.items():
                    send_to_kafka(
                        timestamp,
                        device_name,
                        data_item,
                        data_info['value'],
                        data_info['category']
                    )

            except Exception as e:
                log_with_thread(f"Initialization failed: {e}. Retrying...", filepath)
                if file_handle:
                    file_handle.close()
                monitor_state = {}
                time.sleep(SLEEP_SECONDS * 4)
                continue

        # --- 2. Continuous Monitoring Loop ---

        # 2a. Check for file truncation/rotation
        try:
            current_size = os.path.getsize(filepath)
        except FileNotFoundError:
            log_with_thread(f"Warning: File temporarily inaccessible. Forcing re-initialization.", filepath)
            if file_handle:
                file_handle.close()
            monitor_state = {}
            continue

        if current_size < monitor_state['current_pointer']:
            log_with_thread(f"*** Log file truncated/rotated. Resetting file position. ***", filepath)
            file_handle.seek(0)
            monitor_state['current_pointer'] = 0
            monitor_state['last_state'].clear() # Clear state to ensure next line sends full snapshot
            monitor_state['is_post_reset_first_line'] = True

        file_handle.seek(monitor_state['current_pointer'])

        # 2b. Read and process new content
        new_lines = file_handle.readlines()

        # --- Heartbeat Check (Send once per minute) ---
        current_time = time.time()
        if current_time - monitor_state['last_heartbeat_time'] >= 60.0:
            # Generate fresh timestamp for the heartbeat message
            heartbeat_timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")
            # Note: Heartbeats use empty device_name/data_item for the main server heartbeat
            send_to_kafka(heartbeat_timestamp, "", "", "TRUE", "heartbeat")
            monitor_state['last_heartbeat_time'] = current_time

        if new_lines:
            for line in new_lines:
                line = line.strip()
                if not line.startswith('{'):
                    continue

                try:
                    current_data = json.loads(line)
                except json.JSONDecodeError:
                    log_with_thread(f"Warning: Skipping invalid JSON line: {line[:50]}...", filepath)
                    continue

                current_timestamp = current_data.get('timestamp', '')
                current_state_line = flatten_json_data(current_data.get('data_items', {}))

                # Check for changes (differential logging)
                changed_items = {}
                is_post_reset_first_line = monitor_state['is_post_reset_first_line']

                for data_item, current_data_info in current_state_line.items():
                    current_value = current_data_info['value']

                    last_data_info = monitor_state['last_state'].get(data_item)
                    last_value = last_data_info['value'] if last_data_info else None

                    # Only send if it's the first line after reset, or the value has changed
                    if is_post_reset_first_line or current_value != last_value:
                        changed_items[data_item] = current_data_info

                # Output differential data to Kafka
                if changed_items:
                    if is_post_reset_first_line:
                        log_with_thread(f"--- Sending Full State Snapshot Post-Truncation ({current_timestamp}) ---", filepath)

                    for data_item, data_info in changed_items.items():
                        if data_item == "countdown_seconds": continue

                        send_to_kafka(
                            current_timestamp,
                            device_name,
                            data_item,
                            data_info['value'],
                            data_info['category']
                        )

                        # Update the last state
                        monitor_state['last_state'][data_item] = data_info

                monitor_state['is_post_reset_first_line'] = False

            # Update file pointer after processing all lines
            monitor_state['current_pointer'] = file_handle.tell()

        # 2c. Sleep for the polling interval
        time.sleep(SLEEP_SECONDS)


if __name__ == "__main__":

    try:
        PRODUCER = initialize_kafka(KAFKA_BROKERS)
    except Exception as e:
        print(f"[{datetime.now().strftime("%Y-%m-%d %H:%M:%S")}] Failed to start script due to Kafka initialization error.", file=sys.stderr)
        sys.exit(1)

    threads = []

    # 1. Start Monitor Processes
    for i, filepath in enumerate(LOG_FILES):
        if i == int(MAX_LOG_FILES): break

        thread_name = f"Monitor-{i:02d}"
        t = threading.Thread(target=log_monitor_worker, args=(filepath,), name=thread_name)
        t.daemon = True # Allows the main program to exit even if threads are still running
        threads.append(t)
        t.start()
        print(f"[{datetime.now().strftime("%Y-%m-%d %H:%M:%S")}] Started thread {thread_name} for file: {filepath}", file=sys.stderr)

    print(f"[{datetime.now().strftime("%Y-%m-%d %H:%M:%S")}] \n--- Started {len(threads)} Monitoring Threads. Main thread entering idle loop. ---", file=sys.stderr)

    # 2. Main Thread Idle Loop
    # Keep the main thread alive so the daemon worker threads can continue their work.
    try:
        while True:
            # Flush the producer queue periodically from the main thread just in case any messages were missed.
            if PRODUCER:
                PRODUCER.flush(timeout=0.1)
            time.sleep(1)
    except KeyboardInterrupt:
        print(f"[{datetime.now().strftime("%Y-%m-%d %H:%M:%S")}] Shutting down monitor...", file=sys.stderr)
    except Exception as e:
        print(f"[{datetime.now().strftime("%Y-%m-%d %H:%M:%S")}] Main thread error: {e}", file=sys.stderr)
    finally:
        if PRODUCER:
            # Wait for any outstanding messages to be delivered or fail
            print(f"[{datetime.now().strftime("%Y-%m-%d %H:%M:%S")}] Flushing final producer queue...", file=sys.stderr)
            PRODUCER.flush()
        sys.exit(0)
