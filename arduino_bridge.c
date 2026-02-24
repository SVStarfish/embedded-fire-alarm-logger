#define _POSIX_C_SOURCE 200809L

#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <syslog.h>
#include <time.h>
#include <unistd.h>
#include <pthread.h>
#include <sqlite3.h>
#include <mosquitto.h>
#include <termios.h>


#define SERIAL_PORT           "/dev/ttyUSB0"
#define DB_PATH               "./sensor.db"
#define USE_MQTT              1
#define MQTT_HOST             "broker.hivemq.com"
#define MQTT_PORT             1883
#define MQTT_TOPIC            "sensors/arduino/v2995998"
#define BATCH_SIZE            25
#define BATCH_INTERVAL_SEC     3
#define SERIAL_RECONNECT_MAX   30
#define MQTT_RECONNECT_MAX     60

#define FRAME_LEN         6
#define FRAME_HEADER_0    0xAA
#define FRAME_HEADER_1    0x55
#define BAUD              9600
#define BUF_SIZE          64
#define JSON_SIZE         128
#define QUEUE_CAP         128

static volatile int g_shutdown = 0;
static volatile int g_producer_finished = 0;
static volatile int g_mqtt_need_reconnect = 0;

typedef struct {
    uint16_t adc;
    int      alarm;
} frame_t;

typedef struct {
    char     ts[32];
    uint16_t adc;
    int      alarm;
} record_t;

typedef struct {
    record_t       buf[QUEUE_CAP];
    int            head, tail, count;
    pthread_mutex_t mutex;
    pthread_cond_t  cond;
} queue_t;

/* ------------ queue ------------ */
static void queue_init(queue_t *q) {
    memset(q, 0, sizeof(*q));
    pthread_mutex_init(&q->mutex, NULL);
    pthread_cond_init(&q->cond, NULL);
}

static void queue_signal(queue_t *q) {
    pthread_mutex_lock(&q->mutex);
    pthread_cond_signal(&q->cond);
    pthread_mutex_unlock(&q->mutex);
}

static int queue_push(queue_t *q, const record_t *r) {
    pthread_mutex_lock(&q->mutex);
    if (q->count >= QUEUE_CAP) {
        pthread_mutex_unlock(&q->mutex);
        return -1;
    }
    q->buf[q->head] = *r;
    q->head = (q->head + 1) % QUEUE_CAP;
    q->count++;
    pthread_cond_signal(&q->cond);
    pthread_mutex_unlock(&q->mutex);
    return 0;
}

static int queue_pop(queue_t *q, record_t *out, int timeout_ms) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    ts.tv_sec += timeout_ms / 1000;
    ts.tv_nsec += (timeout_ms % 1000) * 1000000;
    if (ts.tv_nsec >= 1000000000) { ts.tv_sec++; ts.tv_nsec -= 1000000000; }

    pthread_mutex_lock(&q->mutex);
    while (q->count == 0) {
        if (g_producer_finished) {
            pthread_mutex_unlock(&q->mutex);
            return 0;
        }
        if (timeout_ms <= 0) {
            pthread_mutex_unlock(&q->mutex);
            return 0;
        }
        int e = pthread_cond_timedwait(&q->cond, &q->mutex, &ts);
        if (e == ETIMEDOUT) {
            pthread_mutex_unlock(&q->mutex);
            return 0;
        }
    }
    *out = q->buf[q->tail];
    q->tail = (q->tail + 1) % QUEUE_CAP;
    q->count--;
    pthread_mutex_unlock(&q->mutex);
    return 1;
}

static int queue_empty(queue_t *q) {
    pthread_mutex_lock(&q->mutex);
    int empty = (q->count == 0);
    pthread_mutex_unlock(&q->mutex);
    return empty;
}

/* ------------ serial ------------ */
static int serial_open(const char *path, int baud) {
    int fd = open(path, O_RDWR | O_NOCTTY | O_NONBLOCK);
    if (fd < 0) return -1;
    struct termios t;
    if (tcgetattr(fd, &t) != 0) { close(fd); return -1; }
    cfsetispeed(&t, baud);
    cfsetospeed(&t, baud);
    t.c_cflag &= ~PARENB;
    t.c_cflag &= ~CSTOPB;
    t.c_cflag &= ~CSIZE;
    t.c_cflag |= CS8;
    t.c_cflag |= CREAD | CLOCAL;
    t.c_lflag &= ~(ICANON | ECHO | ECHOE | ISIG);
    t.c_iflag &= ~(IXON | IXOFF | IXANY);
    t.c_iflag &= ~(INLCR | ICRNL | IGNCR);
    t.c_oflag &= ~OPOST;
    t.c_cc[VMIN] = 0;
    t.c_cc[VTIME] = 1;
    if (tcsetattr(fd, TCSANOW, &t) != 0) { close(fd); return -1; }
    return fd;
}

static void align_buffer(uint8_t *buf, int *len) {
    while (*len >= 2 && (buf[0] != FRAME_HEADER_0 || buf[1] != FRAME_HEADER_1)) {
        memmove(buf, buf + 1, *len - 1);
        (*len)--;
    }
    if (*len == 1 && buf[0] != FRAME_HEADER_0) *len = 0;
}

static int parse_frame(const uint8_t *data, frame_t *out) {
    if (data[0] != FRAME_HEADER_0 || data[1] != FRAME_HEADER_1) return 0;
    uint8_t csum = data[2] ^ data[3] ^ data[4];
    if (csum != data[5]) return 0;
    out->adc = (uint16_t)((data[2] << 8) | data[3]);
    out->alarm = data[4] ? 1 : 0;
    return 1;
}

/* ------------ sqlite ------------ */
static sqlite3 *db_open(const char *path) {
    sqlite3 *db = NULL;
    if (sqlite3_open(path, &db) != SQLITE_OK) return NULL;
    const char *sql = "CREATE TABLE IF NOT EXISTS sensor_log ("
        "id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL, "
        "adc INTEGER NOT NULL, alarm INTEGER NOT NULL, "
        "created_at TEXT DEFAULT (datetime('now','localtime')));";
    char *err = NULL;
    if (sqlite3_exec(db, sql, NULL, NULL, &err) != SQLITE_OK) {
        syslog(LOG_ERR, "sqlite: %s", err ? err : "?");
        if (err) sqlite3_free(err);
        sqlite3_close(db);
        return NULL;
    }
    return db;
}

static int db_insert_batch(sqlite3 *db, const record_t *recs, int n) {
    if (n <= 0) return 0;
    if (sqlite3_exec(db, "BEGIN", NULL, NULL, NULL) != SQLITE_OK) return -1;
    sqlite3_stmt *stmt = NULL;
    const char *sql = "INSERT INTO sensor_log (ts, adc, alarm) VALUES (?, ?, ?);";
    if (sqlite3_prepare_v2(db, sql, -1, &stmt, NULL) != SQLITE_OK) {
        sqlite3_exec(db, "ROLLBACK", NULL, NULL, NULL);
        return -1;
    }
    for (int i = 0; i < n; i++) {
        sqlite3_bind_text(stmt, 1, recs[i].ts, -1, SQLITE_TRANSIENT);
        sqlite3_bind_int(stmt, 2, (int)recs[i].adc);
        sqlite3_bind_int(stmt, 3, recs[i].alarm);
        if (sqlite3_step(stmt) != SQLITE_DONE) {
            sqlite3_finalize(stmt);
            sqlite3_exec(db, "ROLLBACK", NULL, NULL, NULL);
            return -1;
        }
        sqlite3_reset(stmt);
    }
    sqlite3_finalize(stmt);
    return (sqlite3_exec(db, "COMMIT", NULL, NULL, NULL) == SQLITE_OK) ? 0 : -1;
}

static void get_timestamp(char *buf, size_t size) {
    time_t now = time(NULL);
    struct tm tm;
    localtime_r(&now, &tm);
    strftime(buf, size, "%Y-%m-%dT%H:%M:%S", &tm);
}

/* ------------ writer thread ------------ */
typedef struct {
    queue_t       *queue;
    sqlite3       *db;
    struct mosquitto *mqtt;
    int           use_mqtt;
    char          mqtt_topic[64];
    int           batch_size;
    int           batch_interval_sec;
} writer_ctx_t;

static void *writer_thread_fn(void *arg) {
    writer_ctx_t *ctx = (writer_ctx_t *)arg;
    record_t batch[64];
    int nbatch = 0;
    time_t deadline = time(NULL) + (time_t)ctx->batch_interval_sec;
    int timeout_ms = 500;

    while (1) {
        record_t rec;
        int got = queue_pop(ctx->queue, &rec, timeout_ms);
        if (got) {
            if (nbatch < (int)(sizeof(batch)/sizeof(batch[0])))
                batch[nbatch++] = rec;
        }
        time_t now = time(NULL);
        int flush = (nbatch >= ctx->batch_size) || (nbatch > 0 && now >= deadline) ||
                    (nbatch > 0 && g_producer_finished && queue_empty(ctx->queue));
        if (!flush && !g_producer_finished)
            continue;
        if (nbatch == 0) {
            if (g_producer_finished && queue_empty(ctx->queue))
                break;
            deadline = now + (time_t)ctx->batch_interval_sec;
            continue;
        }
        if (db_insert_batch(ctx->db, batch, nbatch) != 0)
            syslog(LOG_ERR, "db insert batch failed");
        for (int i = 0; i < nbatch && ctx->use_mqtt && ctx->mqtt; i++) {
            if (g_mqtt_need_reconnect) {
                int retry = 0;
                int wait = 5;
                while (retry < 10 && !g_shutdown) {
                    if (mosquitto_reconnect(ctx->mqtt) == MOSQ_ERR_SUCCESS) {
                        syslog(LOG_INFO, "MQTT reconnected");
                        g_mqtt_need_reconnect = 0;
                        break;
                    }
                    sleep(wait);
                    wait = (wait < MQTT_RECONNECT_MAX) ? wait * 2 : MQTT_RECONNECT_MAX;
                    retry++;
                }
                if (g_mqtt_need_reconnect)
                    syslog(LOG_WARNING, "MQTT reconnect failed, will retry later");
            }
            if (!g_mqtt_need_reconnect && ctx->mqtt) {
                char json[JSON_SIZE];
                snprintf(json, sizeof(json), "{\"timestamp\":\"%.31s\",\"adc\":%u,\"alarm\":%d}",
                         batch[i].ts, (unsigned)batch[i].adc, batch[i].alarm);
                mosquitto_publish(ctx->mqtt, NULL, ctx->mqtt_topic, (int)strlen(json), json, 0, false);
            }
        }
        nbatch = 0;
        deadline = time(NULL) + (time_t)ctx->batch_interval_sec;
        if (g_producer_finished && queue_empty(ctx->queue))
            break;
    }
    return NULL;
}

static void on_mqtt_disconnect(struct mosquitto *mosq, void *obj, int rc) {
    (void)mosq;
    (void)obj;
    syslog(LOG_WARNING, "MQTT disconnected (rc=%d), will reconnect", rc);
    g_mqtt_need_reconnect = 1;
}

static void on_signal(int sig) {
    (void)sig;
    g_shutdown = 1;
    g_producer_finished = 1;
}

int main(void) {
    openlog("arduino-bridge", LOG_PID | LOG_CONS, LOG_DAEMON);
    syslog(LOG_INFO, "starting, serial=%s, db=%s", SERIAL_PORT, DB_PATH);
    signal(SIGTERM, on_signal);
    signal(SIGINT, on_signal);

    char db_dir[256];
    snprintf(db_dir, sizeof(db_dir), "%s", DB_PATH);
    char *last = strrchr(db_dir, '/');
    if (last) {
        *last = '\0';
        if (mkdir(db_dir, 0755) != 0 && errno != EEXIST)
            fprintf(stderr, "arduino_bridge: mkdir %s: %s\n", db_dir, strerror(errno));
    }

    sqlite3 *db = db_open(DB_PATH);
    if (!db) {
        fprintf(stderr, "arduino_bridge: cannot open db: %s (check path and permissions)\n", DB_PATH);
        syslog(LOG_ERR, "cannot open db: %s", DB_PATH);
        closelog();
        return 1;
    }

    int ser_fd = serial_open(SERIAL_PORT, B9600);
    if (ser_fd < 0) {
        fprintf(stderr, "arduino_bridge: cannot open serial: %s (device present? permission?)\n", SERIAL_PORT);
        syslog(LOG_ERR, "cannot open serial: %s", SERIAL_PORT);
        sqlite3_close(db);
        closelog();
        return 1;
    }

    struct mosquitto *mqtt = NULL;
    int use_mqtt = USE_MQTT;
    if (use_mqtt) {
        mosquitto_lib_init();
        mqtt = mosquitto_new("arduino_bridge", true, NULL);
        if (mqtt) {
            mosquitto_disconnect_callback_set(mqtt, on_mqtt_disconnect);
            if (mosquitto_connect(mqtt, MQTT_HOST, MQTT_PORT, 60) == MOSQ_ERR_SUCCESS) {
                mosquitto_loop_start(mqtt);
                syslog(LOG_INFO, "MQTT connected to %s:%d", MQTT_HOST, MQTT_PORT);
            } else {
                syslog(LOG_WARNING, "MQTT connect failed, continuing without MQTT");
                use_mqtt = 0;
                mosquitto_destroy(mqtt);
                mqtt = NULL;
            }
        }
    }

    queue_t queue;
    queue_init(&queue);
    writer_ctx_t wctx = {
        .queue = &queue,
        .db = db,
        .mqtt = mqtt,
        .use_mqtt = use_mqtt,
        .batch_size = BATCH_SIZE,
        .batch_interval_sec = BATCH_INTERVAL_SEC,
    };
    snprintf(wctx.mqtt_topic, sizeof(wctx.mqtt_topic), "%s", MQTT_TOPIC);

    pthread_t writer_th;
    if (pthread_create(&writer_th, NULL, writer_thread_fn, &wctx) != 0) {
        fprintf(stderr, "arduino_bridge: pthread_create writer failed\n");
        syslog(LOG_ERR, "pthread_create writer failed");
        close(ser_fd);
        sqlite3_close(db);
        if (mqtt) { mosquitto_destroy(mqtt); mosquitto_lib_cleanup(); }
        closelog();
        return 1;
    }

    fprintf(stderr, "arduino_bridge: running (serial=%s, db=%s). Ctrl+C to stop.\n", SERIAL_PORT, DB_PATH);

    uint8_t buf[BUF_SIZE];
    int nbuf = 0;
    char ts[32];
    record_t rec;
    int serial_fail_count = 0;
    int serial_wait = 1;

    while (!g_shutdown) {
        uint8_t tmp[32];
        ssize_t n = read(ser_fd, tmp, sizeof(tmp));
        if (n < 0) {
            if (errno != EAGAIN && errno != EWOULDBLOCK) {
                serial_fail_count++;
                if (serial_fail_count >= 3) {
                    syslog(LOG_WARNING, "serial read failed repeatedly, reconnecting");
                    close(ser_fd);
                    ser_fd = -1;
                    serial_fail_count = 0;
                    serial_wait = 1;
                }
            }
        } else if (n > 0) {
            serial_fail_count = 0;
            serial_wait = 1;
            if (nbuf + n > BUF_SIZE) nbuf = 0;
            memcpy(buf + nbuf, tmp, (size_t)n);
            nbuf += (int)n;
        }

        if (ser_fd < 0) {
            sleep(serial_wait);
            ser_fd = serial_open(SERIAL_PORT, B9600);
            if (ser_fd >= 0) {
                syslog(LOG_INFO, "serial reconnected: %s", SERIAL_PORT);
                serial_wait = 1;
            } else {
                serial_wait = (serial_wait < SERIAL_RECONNECT_MAX) ? serial_wait * 2 : SERIAL_RECONNECT_MAX;
            }
            continue;
        }

        align_buffer(buf, &nbuf);
        if (nbuf < FRAME_LEN) {
            struct timespec ts = {0, 80000000};
            nanosleep(&ts, NULL);
            continue;
        }

        frame_t frame;
        if (!parse_frame(buf, &frame)) {
            memmove(buf, buf + 1, nbuf - 1);
            nbuf--;
            continue;
        }
        memmove(buf, buf + FRAME_LEN, nbuf - FRAME_LEN);
        nbuf -= FRAME_LEN;

        get_timestamp(ts, sizeof(ts));
        snprintf(rec.ts, sizeof(rec.ts), "%s", ts);
        rec.adc = frame.adc;
        rec.alarm = frame.alarm;
        if (queue_push(&queue, &rec) != 0)
            syslog(LOG_WARNING, "queue full, drop record");
    }

    g_producer_finished = 1;
    queue_signal(&queue);
    pthread_join(writer_th, NULL);

    if (mqtt) {
        mosquitto_loop_stop(mqtt, false);
        mosquitto_disconnect(mqtt);
        mosquitto_destroy(mqtt);
        mosquitto_lib_cleanup();
    }
    if (ser_fd >= 0) close(ser_fd);
    sqlite3_close(db);
    syslog(LOG_INFO, "shutting down");
    closelog();
    return 0;
}
