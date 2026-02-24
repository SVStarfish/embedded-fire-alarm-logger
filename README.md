# Embedded Fire Alarm System — Serial Bridge & Data Logger

This project simulates an embedded fire alarm system. An Arduino board collects and processes sensor data, controls LED blinking and a buzzer, sends data to a Raspberry Pi over USB serial, stores it in an SQLite database, and publishes it to an MQTT broker.

The goal of this project is to practice FreeRTOS concepts and to build a long-running daemon featuring multithreading, a thread safe ring buffer for inter-thread communication, batching, and automatic reconnection logic.

---

## What it does

- Arduino samples an analog input and decides whether an “alarm” should fire.
- Every few hundred milliseconds it sends a **6‑byte binary frame** over serial.
- A C program on the Raspberry Pi:
  - reads and parses the frames,
  - adds a timestamp,
  - buffers data in memory,
  - writes it in batches to a SQLite database,
  - and publishes JSON messages to an MQTT topic.

---

## Hardware and protocol

- **Hardware**
  - Arduino UNO
  - Raspberry Pi 4B
  - USB cable

- **Serial settings**
  - 9600 baud, 8N1

- **Frame layout (6 bytes)**
  [0xAA] [0x55] [adc_hi] [adc_lo] [alarm] [xor_checksum]

  - `0xAA 0x55` — header
  - `adc_hi adc_lo` — 16‑bit ADC value (big endian)
  - `alarm` — 0 or 1
  - `xor_checksum` — `adc_hi ^ adc_lo ^ alarm`

---

## Arduino side

The sketch is in `V3.ino`. It uses **Arduino FreeRTOS** with three tasks:

| Task            | Stack | Priority | Role |
|-----------------|-------|----------|------|
| `SamplingTask`  | 300   | 3        | Reads ADC on pin A0 every 100 ms, applies exponential smoothing (α=0.2), compares to threshold 800, writes `{adc, alarm}` to a queue |
| `AlarmOutputTask` | 128 | 2      | Reads from queue, blinks LED (pin 13), drives buzzer (pin 11) — faster beep when alarm is high |
| `SerialTask`    | 256   | 1        | Reads from queue, builds 6-byte frame, sends over Serial at 9600 baud (mutex-protected) |

- **Pins**: A0 (ADC), 13 (LED), 11 (buzzer)
- **Queue**: `xQueueCreate(1, sizeof(sensor_msg_t))` — size 1, `xQueueOverwrite` so the latest sample always wins
- **Mutex**: `xSerialMutex` guards `Serial.write` so only one task uses the UART at a time

---

## Raspberry Pi side (C daemon)

The main program is `arduino_bridge.c`. It runs as a simple daemon‑style process:

- **Threads**
  - **Reader thread (main)**: opens the serial port, reads bytes, re‑syncs on the header, checks the checksum, converts the frame into a record, and pushes it into a bounded queue.
  - **Writer thread**: pops records from the queue, builds batches, writes them into SQLite in one transaction, and publishes MQTT messages.

- **Queue**
  - Fixed‑size ring buffer.
  - Protected by a mutex + condition variable.
  - If the queue is full, the newest record is dropped instead of blocking the reader.  
    (Better to lose one record than to let the serial buffer overflow and lose everything.)

- **Shutdown**
  - `SIGINT` / `SIGTERM` are caught.
  - The signal handler only sets flags.
  - The main thread tells the writer to finish, joins it, then closes the database, MQTT client, and serial file descriptor.

---

## Dependencies

On the Raspberry Pi:

```bash
sudo apt update
sudo apt install -y build-essential libsqlite3-dev libmosquitto-dev
```

---

## Building

From working directory:

```bash
make
```

This builds an executable called `arduino_bridge`.

To clean:

```bash
make clean
```

To install into `/usr/local/bin`:

```bash
sudo make install
```

---

## Running

```bash
./arduino_bridge
```

By default it will open `/dev/ttyUSB0`, create or reuse `./sensor.db`, connect to a public MQTT broker, log to syslog with the tag `arduino-bridge`, and print fatal errors to stderr.

To follow the logs on a systemd-based system:

```bash
journalctl -t arduino-bridge -f
```

---

## Configuration

There is no config file. All settings are `#define`s at the top of `arduino_bridge.c`:

| Macro                | Meaning                                    | Default                    |
|----------------------|--------------------------------------------|----------------------------|
| `SERIAL_PORT`        | Serial device path                         | `/dev/ttyUSB0`             |
| `DB_PATH`            | SQLite database path                       | `./sensor.db`              |
| `USE_MQTT`           | Enable MQTT (0 = off, 1 = on)              | `1`                        |
| `MQTT_HOST`          | MQTT broker host                           | `broker.hivemq.com`        |
| `MQTT_PORT`          | MQTT port                                  | `1883`                     |
| `MQTT_TOPIC`         | MQTT topic name                            | `sensors/arduino/v2995998` |
| `BATCH_SIZE`         | Max records per batch write                | `25`                       |
| `BATCH_INTERVAL_SEC` | Max seconds before flushing a batch        | `3`                        |
| `QUEUE_CAP`          | In-memory queue size (records)             | `128`                      |

Rebuild after changing any of these:

```bash
make clean
make
```

---

## Database

On first run, the program creates a SQLite database at `DB_PATH` (default `./sensor.db`) with a single table:

```sql
CREATE TABLE IF NOT EXISTS sensor_log (
  id         INTEGER PRIMARY KEY AUTOINCREMENT,
  ts         TEXT    NOT NULL,
  adc        INTEGER NOT NULL,
  alarm      INTEGER NOT NULL,
  created_at TEXT    DEFAULT (datetime('now','localtime'))
);
```

Quick check (when running in the same directory as `sensor.db`):

```bash
sqlite3 sensor.db 'SELECT * FROM sensor_log ORDER BY id DESC LIMIT 10;'
```

When running under systemd, the DB is at `/opt/arduino-bridge/sensor.db`:

```bash
sqlite3 /opt/arduino-bridge/sensor.db 'SELECT * FROM sensor_log ORDER BY id DESC LIMIT 10;'
```

---

## MQTT

If `USE_MQTT` is set to `1`, each record is published as JSON to `MQTT_TOPIC`:

```json
{"timestamp": "2025-02-11T12:00:00", "adc": 512, "alarm": 0}
```

Subscribe:

```bash
mosquitto_sub -h broker.hivemq.com -p 1883 -t sensors/arduino/v2995998 -v
```

The code includes reconnect logic: when the client disconnects, the callback sets a flag; the writer thread retries with exponential backoff.

---

## Systemd

```bash
sudo mkdir -p /opt/arduino-bridge
sudo cp arduino_bridge /opt/arduino-bridge/
sudo cp arduino-bridge.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable arduino-bridge
sudo systemctl start arduino-bridge
```

Check status and logs:

```bash
sudo systemctl status arduino-bridge
journalctl -u arduino-bridge -f
```