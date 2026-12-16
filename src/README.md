# EventHub — локальний брокер подій (ЛР №7, варіант 1)

Процеси: `server` (Broker), `client` (A, B, C, L1..L10), `archive` (помічник, запускається сервером).
IPC: **TCP loopback 127.0.0.1** (клієнти ↔ сервер) + **два анонімні канали** (сервер ↔ Archive; stdin/stdout через dup2).

## Збірка і запуск (Linux)
    make
    ./server --port 50707            # запускає ./archive сам; пише journal.csv, events.csv
    ./client --port 50707 --id A     # команди зі stdin: SUB TEMP, PUB E1 TEMP 21, STATS, QUIT
    make test                        # T1-T8 + експеримент T7, результати в artifacts/

## Формат кадрів (UTF-8, `;`, завершення LF, без `;`/CR/LF у полях)
    REQ;<request_id>;<client_id>;<OP>;<arg1>;...      запит <= 512 байт
    RES;<request_id>;OK;<data...>   |   RES;<request_id>;ERR;<code>
    EVT;EVENT;<event_id>;<topic>;<value>              відповідь/подія <= 4096 байт

`request_id` — ціле, строго зростає в межах з'єднання; один незавершений REQ на з'єднання.

| OP | Аргументи | Результат |
|---|---|---|
| HELLO | — | OK;<pid сервера>. Прив'язує A/B/C/L1..L10 до з'єднання |
| SUB / UNSUB | TEMP\|BUILD | OK;SUBSCRIBED / OK;ALREADY / OK;UNSUBSCRIBED / ERR NOT_FOUND |
| PUB | event_id topic value | після ACK Archive: OK;ACCEPTED, далі EVT підписникам |
| STATS | — | OK;BUILD=n,TEMP=n;<клієнт:тема,...> |
| PROBE | token | OK;token (через сервер і Archive) |
| DIAG | — | OK;pid сервера;pid Archive;cpu_us;rss_kb |
| QUIT | — | OK;BYE, розрив |

Коди ERR: BAD_REQUEST, UNKNOWN_OP, BAD_STATE (немає HELLO), DUPLICATE (ID клієнта або події), NOT_FOUND, HELPER_ERROR, BUSY.
Межі: до 20 клієнтів, до 1000 подій; event_id `[A-Za-z0-9_]{1,16}`, value 1..64 символи.

## Внутрішній протокол сервер ↔ Archive (LF)
    PUB;id;topic;value -> ACK;id | ERR;id;DUP        PROBE;token -> ACK;token        END -> вихід

## Помилки та політики
- Archive завершився/не відповів 10 с → `ERR HELPER_ERROR`, безпечні операції (SUB, STATS) працюють.
- Клієнт не читає сокет: `SO_SNDTIMEO`=1 с, при невдачі — відключення із записом `SLOW_DISCONNECT`.
- Розрив без QUIT: EOF → підписки й ID клієнта звільняються, запис `DISCONNECT` у журналі.
