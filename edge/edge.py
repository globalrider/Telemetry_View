import json, random, time, sqlite3, threading, uuid
from kafka import KafkaProducer

BLE_HEART_RATE_SERVICE = '0000180d-0000-1000-8000-00805f9b34fb'
BLE_ALERT_CHAR = '00002a37-0000-1000-8000-00805f9b34fb'

state_lock = threading.Lock()
kafka_online = False
last_ble_sent = {}

def set_kafka_online(online: bool):
    global kafka_online
    with state_lock:
        kafka_online = online

def is_kafka_online() -> bool:
    with state_lock:
        return kafka_online

def ble_offline_fallback(db: sqlite3.Connection, event: dict):
    now = time.time()
    pid = event['patientId']
    if now - last_ble_sent.get(pid, 0) < 5.0:
        return
    last_ble_sent[pid] = now
    payload = json.dumps({
        'p': pid,
        'hr': event['heartRate'],
        'spo2': event['spo2'],
        'temp': event['temperature'],
        'ts': event['timestamp'],
        'svc': BLE_HEART_RATE_SERVICE,
        'char': BLE_ALERT_CHAR,
        'offline': True,
    })
    db.execute(
        'INSERT INTO ble_alerts(patient_id, heart_rate, spo2, temperature, mode, payload, created_at) VALUES (?,?,?,?,?,?,?)',
        (pid, event['heartRate'], event['spo2'], event['temperature'], 'SIMULATED_BLE_FALLBACK', payload, int(now * 1000)),
    )
    db.commit()
    print('BLE_OFFLINE_ALERT (software fallback, no adapter in container):', payload, flush=True)

# Synthetic engineering test signals, not clinical measurements.
def generate():
    db = sqlite3.connect('/data/buffer.db', timeout=10)
    db.execute('CREATE TABLE IF NOT EXISTS pending (id INTEGER PRIMARY KEY AUTOINCREMENT, payload TEXT)')
    db.execute('CREATE TABLE IF NOT EXISTS ble_alerts (id INTEGER PRIMARY KEY AUTOINCREMENT, patient_id TEXT, heart_rate INTEGER, spo2 INTEGER, temperature REAL, mode TEXT, payload TEXT, created_at INTEGER)')
    db.commit()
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
                ble_offline_fallback(db, event)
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
    db.execute('CREATE TABLE IF NOT EXISTS pending (id INTEGER PRIMARY KEY AUTOINCREMENT, payload TEXT)')
    db.execute('CREATE TABLE IF NOT EXISTS ble_alerts (id INTEGER PRIMARY KEY AUTOINCREMENT, patient_id TEXT, heart_rate INTEGER, spo2 INTEGER, temperature REAL, mode TEXT, payload TEXT, created_at INTEGER)')
    db.commit(); db.close()
    threading.Thread(target=transmit, daemon=True).start()
    generate()
