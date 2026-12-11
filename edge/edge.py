import json, os, random, struct, time, sqlite3, threading, uuid
from kafka import KafkaProducer

BLE_HEART_RATE_SERVICE = '0000180d-0000-1000-8000-00805f9b34fb'
BLE_ALERT_CHAR = '00002a37-0000-1000-8000-00805f9b34fb'
BLE_ATT_MTU = 20
BLE_MAX_RETRIES = 3
BLE_BACKOFF_BASE_SEC = 0.25
SOS_BEACON_PATH = '/data/sos_beacon.json'
SOS_COOLDOWN_SEC = 10.0

state_lock = threading.Lock()
kafka_online = False
last_ble_sent = {}
last_sos_sent = {}

def set_kafka_online(online: bool):
    global kafka_online
    with state_lock:
        kafka_online = online

def is_kafka_online() -> bool:
    with state_lock:
        return kafka_online

def has_ble_adapter() -> bool:
    if os.environ.get('BLE_SIMULATE_LINK', '0') == '1':
        return True
    bt_dir = '/sys/class/bluetooth'
    try:
        return os.path.isdir(bt_dir) and len(os.listdir(bt_dir)) > 0
    except OSError:
        return False

def crc8(data: bytes) -> int:
    crc = 0
    for byte in data:
        crc ^= byte
        for _ in range(8):
            crc = ((crc << 1) ^ 0x07) & 0xFF if (crc & 0x80) else (crc << 1) & 0xFF
    return crc

def encode_compact_ble_frame(event: dict) -> bytes:
    """Pack vitals into a single 13-byte MTU-safe binary frame with CRC-8."""
    pid_str = str(event.get('patientId', 'P0'))
    pid_num = int(''.join(ch for ch in pid_str if ch.isdigit()) or '0')
    flags = (0x01 if event.get('demoAlert') else 0x00) | 0x02  # bit 1 = offline
    temp_tenths = int(round(float(event.get('temperature', 0)) * 10))
    body = struct.pack(
        '>BBHHBHBBB',
        0xBE,
        flags,
        pid_num & 0xFFFF,
        int(event.get('heartRate', 0)) & 0xFFFF,
        int(event.get('spo2', 0)) & 0xFF,
        temp_tenths & 0xFFFF,
        int(event.get('respiratoryRate', 0)) & 0xFF,
        int(event.get('bpSystolic', 0)) & 0xFF,
        int(event.get('bpDiastolic', 0)) & 0xFF,
    )
    return body + bytes([crc8(body)])

def chunk_ble_payload(data: bytes, mtu: int = BLE_ATT_MTU) -> list[bytes]:
    """Fragment payload into sequence-numbered BLE GATT frames (2-byte header + chunk)."""
    chunk_size = max(1, mtu - 2)
    chunks = [data[i:i + chunk_size] for i in range(0, len(data), chunk_size)] or [b'']
    total = len(chunks)
    return [bytes([idx & 0xFF, total & 0xFF]) + chunk for idx, chunk in enumerate(chunks)]

def init_tables(db: sqlite3.Connection):
    db.execute('CREATE TABLE IF NOT EXISTS pending (id INTEGER PRIMARY KEY AUTOINCREMENT, payload TEXT)')
    db.execute('CREATE TABLE IF NOT EXISTS ble_alerts (id INTEGER PRIMARY KEY AUTOINCREMENT, patient_id TEXT, heart_rate INTEGER, spo2 INTEGER, temperature REAL, mode TEXT, payload TEXT, created_at INTEGER)')
    db.execute('CREATE TABLE IF NOT EXISTS sos_events (id INTEGER PRIMARY KEY AUTOINCREMENT, sos_id TEXT, patient_id TEXT, severity TEXT, reason TEXT, payload TEXT, status TEXT, created_at INTEGER)')
    db.commit()

def ble_offline_fallback(db: sqlite3.Connection, event: dict) -> tuple[bool, str]:
    """Run BLE framing + retry/backoff offline dispatch; returns (success, reason)."""
    now = time.time()
    pid = event['patientId']
    compact_frame = encode_compact_ble_frame(event)
    compact_hex = compact_frame.hex()
    json_bytes = json.dumps({
        'p': pid,
        'hr': event['heartRate'],
        'spo2': event['spo2'],
        'temp': event['temperature'],
        'ts': event['timestamp'],
        'offline': True,
    }, separators=(',', ':')).encode('utf-8')
    gatt_frames = chunk_ble_payload(json_bytes, BLE_ATT_MTU)

    force_fail = os.environ.get('BLE_FORCE_FAIL', '0') == '1'
    adapter_ready = has_ble_adapter()

    if force_fail or not adapter_ready:
        reason = 'BLE_FORCE_FAILED' if force_fail else 'NO_LOCAL_BLE_ADAPTER'
        if now - last_ble_sent.get(pid, 0) >= 5.0:
            last_ble_sent[pid] = now
            payload = json.dumps({
                'p': pid,
                'hr': event['heartRate'],
                'spo2': event['spo2'],
                'temp': event['temperature'],
                'ts': event['timestamp'],
                'svc': BLE_HEART_RATE_SERVICE,
                'char': BLE_ALERT_CHAR,
                'mtu': BLE_ATT_MTU,
                'compactHex': compact_hex,
                'chunkedFrames': len(gatt_frames),
                'retries': 0,
                'offline': True,
                'error': reason,
            })
            db.execute(
                'INSERT INTO ble_alerts(patient_id, heart_rate, spo2, temperature, mode, payload, created_at) VALUES (?,?,?,?,?,?,?)',
                (pid, event['heartRate'], event['spo2'], event['temperature'], f'BLE_FAILED:{reason}', payload, int(now * 1000)),
            )
            db.commit()
            print('BLE_OFFLINE_FAILED:', reason, payload, flush=True)
        return False, reason

    if now - last_ble_sent.get(pid, 0) < 5.0:
        return True, 'BLE_COOLDOWN'

    # Retry with exponential backoff across BLE GATT frames
    attempts = 0
    for attempt in range(1, BLE_MAX_RETRIES + 1):
        attempts = attempt
        try:
            # Frame dispatch hook (simulated link when BLE_SIMULATE_LINK=1 or HCI adapter ready)
            if os.environ.get('BLE_SIMULATE_TRANSIENT_FAIL', '0') == '1' and attempt < BLE_MAX_RETRIES:
                raise RuntimeError('TRANSIENT_GATT_TIMEOUT')
            last_ble_sent[pid] = now
            payload = json.dumps({
                'p': pid,
                'hr': event['heartRate'],
                'spo2': event['spo2'],
                'temp': event['temperature'],
                'ts': event['timestamp'],
                'svc': BLE_HEART_RATE_SERVICE,
                'char': BLE_ALERT_CHAR,
                'mtu': BLE_ATT_MTU,
                'compactHex': compact_hex,
                'chunkedFrames': len(gatt_frames),
                'retries': attempts - 1,
                'offline': True,
            })
            db.execute(
                'INSERT INTO ble_alerts(patient_id, heart_rate, spo2, temperature, mode, payload, created_at) VALUES (?,?,?,?,?,?,?)',
                (pid, event['heartRate'], event['spo2'], event['temperature'], 'BLE_LOCAL_SENT', payload, int(now * 1000)),
            )
            db.commit()
            print('BLE_OFFLINE_ALERT:', payload, flush=True)
            return True, 'BLE_OK'
        except Exception:
            if attempt < BLE_MAX_RETRIES:
                time.sleep(BLE_BACKOFF_BASE_SEC * (2 ** (attempt - 1)))

    return False, 'BLE_RETRY_EXHAUSTED'

def trigger_sos_fallback(db: sqlite3.Connection, event: dict, ble_reason: str):
    """Escalate to SOS emergency state when both Kafka/network and BLE fail."""
    now = time.time()
    pid = event['patientId']
    if now - last_sos_sent.get(pid, 0) < SOS_COOLDOWN_SEC:
        return
    last_sos_sent[pid] = now
    sos_id = f"SOS-{pid}-{int(now)}"
    reason = f"KAFKA_OFFLINE + {ble_reason}"
    sos_packet = {
        'sosId': sos_id,
        'patientId': pid,
        'severity': 'CRITICAL',
        'reason': reason,
        'fallbackChain': ['KAFKA_OFFLINE', f'BLE_FAILED:{ble_reason}', 'SOS_EMERGENCY'],
        'vitals': {
            'heartRate': event['heartRate'],
            'spo2': event['spo2'],
            'temperature': event['temperature'],
            'respiratoryRate': event['respiratoryRate'],
            'bpSystolic': event['bpSystolic'],
            'bpDiastolic': event['bpDiastolic'],
        },
        'timestamp': event['timestamp'],
        'status': 'ACTIVE',
    }
    payload = json.dumps(sos_packet)
    db.execute(
        'INSERT INTO sos_events(sos_id, patient_id, severity, reason, payload, status, created_at) VALUES (?,?,?,?,?,?,?)',
        (sos_id, pid, 'CRITICAL', reason, payload, 'ACTIVE', int(now * 1000)),
    )
    db.commit()
    try:
        with open(SOS_BEACON_PATH, 'w', encoding='utf-8') as f:
            f.write(payload)
    except OSError as exc:
        print('SOS_BEACON_WRITE_ERR:', type(exc).__name__, flush=True)
    print('SOS_EMERGENCY_TRIGGERED:', payload, flush=True)

# Synthetic engineering test signals, not clinical measurements.
def generate():
    db = sqlite3.connect('/data/buffer.db', timeout=10)
    init_tables(db)
    tick = 0
    while True:
        tick += 1
        for patient in ('P101', 'P102', 'P103'):
            abnormal = patient == 'P102' and tick % 20 >= 15
            start = time.perf_counter()
            hr = random.randint(120, 140) if abnormal else random.randint(70, 90)
            spo2 = random.randint(88, 92) if abnormal else random.randint(96, 99)
            temp = round(random.uniform(38.3, 39.4) if abnormal else random.uniform(36.5, 37.3), 1)
            rr = random.randint(24, 30) if abnormal else random.randint(14, 18)
            bp_sys = random.randint(145, 165) if abnormal else random.randint(112, 126)
            bp_dia = random.randint(92, 102) if abnormal else random.randint(72, 82)
            # Deliberately simple demo rule; not a trained AI model.
            alert = hr > 110 or spo2 < 93 or temp > 38.0
            event = dict(
                eventId=str(uuid.uuid4()),
                patientId=patient,
                heartRate=hr,
                spo2=spo2,
                temperature=temp,
                respiratoryRate=rr,
                bpSystolic=bp_sys,
                bpDiastolic=bp_dia,
                demoAlert=alert,
                timestamp=int(time.time()*1000),
                inferenceMs=(time.perf_counter()-start)*1000,
            )
            db.execute('INSERT INTO pending(payload) VALUES (?)', (json.dumps(event),))
            db.commit()
            print('LOCAL', json.dumps(event), flush=True)
            if alert and not is_kafka_online():
                ble_ok, ble_reason = ble_offline_fallback(db, event)
                if not ble_ok:
                    trigger_sos_fallback(db, event, ble_reason)
        time.sleep(1)

def transmit():
    db = sqlite3.connect('/data/buffer.db', timeout=10)
    producer = None
    while True:
        try:
            if producer is None:
                producer = KafkaProducer(bootstrap_servers='kafka:9092', acks='all',
                    request_timeout_ms=5000, max_block_ms=5000, api_version_auto_timeout_ms=3000)
            rows = db.execute('SELECT id,payload FROM pending ORDER BY id LIMIT 100').fetchall()
            for row_id, payload in rows:
                event = json.loads(payload)
                producer.send('patient-telemetry', key=event['patientId'].encode(), value=payload.encode()).get(timeout=6)
                set_kafka_online(True)
                db.execute('DELETE FROM pending WHERE id=?', (row_id,))
                db.commit()
            if rows: print('SYNC', len(rows), 'events', flush=True)
            else: time.sleep(.3)
        except Exception as exc:
            set_kafka_online(False)
            print('OFFLINE / retry:', type(exc).__name__, flush=True)
            if producer:
                try: producer.close(timeout=0)
                except Exception: pass
            producer = None
            time.sleep(2)

if __name__ == '__main__':
    db = sqlite3.connect('/data/buffer.db')
    init_tables(db); db.close()
    threading.Thread(target=transmit, daemon=True).start()
    generate()
