# Agent API v1

Клиент отправки и backend приёма метрик реализованы. Контракт отправки метрик остаётся совместимым с Agent API v1.

## Приём метрик

Маршрут: `POST /api/v1/agent/metrics`. Полный URL задаётся локально в `connection.json`.

```http
Authorization: Bearer <machine-token>
Content-Type: application/json
User-Agent: kladit-agent/<version>
```

```json
{
  "version": 1,
  "agent_version": "0.3.0",
  "metrics": {
    "collected_at": "2026-11-03T17:00:00Z",
    "cpu_usage_percent": 25,
    "memory_total_bytes": 8589934592,
    "memory_available_bytes": 6442450944,
    "memory_used_bytes": 2147483648,
    "uptime_seconds": 3600,
    "disk": {
      "total_bytes": 107374182400,
      "used_bytes": 21474836480,
      "available_bytes": 80530636800
    },
    "gpus": [
      {
        "uuid": "GPU-00000000-0000-0000-0000-000000000001",
        "index": 0,
        "name": "NVIDIA A100",
        "utilization_percent": 25,
        "vram_total_bytes": 42949672960,
        "vram_used_bytes": 1073741824,
        "temperature_celsius": 42
      }
    ]
  }
}
```

`disk` описывает файловую систему `/`. Занятый объём равен общему минус все свободные блоки, а доступный учитывает блоки, зарезервированные файловой системой. Поэтому `used_bytes + available_bytes` может быть меньше `total_bytes`. Ошибка чтения `/` завершает текущий сбор с ошибкой.

`gpus` содержит NVIDIA GPU из одного запроса `nvidia-smi` в CSV и AMD GPU из amdgpu sysfs. Индексы относятся к текущему порядку NVIDIA. Необязательное поле `uuid` содержит NVIDIA UUID (`GPU-…`), сохраняющий идентичность физической GPU при изменении индекса и перезагрузке. Новый агент запрашивает `uuid` в том же CSV-вызове. Backend принимает старые снимки без UUID, но не использует индекс как устойчивый ключ истории или температурных инцидентов. VRAM переводится из MiB в байты. Недоступное числовое показание передаётся как `null`. При отсутствии NVIDIA/утилиты, таймауте, отказе драйвера, выводе свыше 64 KiB или некорректном CSV пропускаются NVIDIA GPU; AMD собираются независимо. Если карт нет, передаётся `[]`. Каждый NVIDIA-запрос ограничен двумя секундами; отмена сбора через context прерывает весь снимок. Остальные метрики отправляются как обычно.

Агенты до 0.3.0 могут присылать снимок без `disk` и `gpus`. Перед подключением 0.3.0 обновите backend до версии, принимающей эти поля.

Перед развёртыванием агента с UUID проверьте совместимость backend: старые строгие схемы могут отклонять это поле. Версия протокола остаётся 1.

Для истории backend принимает в обработку snapshots не старше 90 секунд и не более чем на 30 секунд в будущем; часы машины должны быть синхронизированы. Повторный/более старый `collected_at` подтверждается без повторной обработки и не продлевает свежесть. `collected_at` должен монотонно увеличиваться между измерениями.

Успех: `204 No Content`. Любой другой статус считается ошибкой, тело ответа игнорируется. При `401`/`403` проверить привязку и отзыв токена; при `429`/`5xx` следующий запуск отправит новый снимок. Агент не повторяет запросы и не хранит очередь метрик. После сбоя сети результат предыдущего запроса может быть неизвестен.

## Требования к backend

- Отдельная аутентификация агентов. Общий `X-Auth-Backend-Secret`, пользовательские cookies и SSH-пароль агенту не передаются.
- Уникальный случайный токен на машину, минимум 32 случайных байта; например base64url. В БД хранится hash токена и связь с сервером/владельцем. По токену backend определяет машину; machine ID из запроса не используется для авторизации.
- Проверять отзыв токена при каждом запросе. Удаление/отвязка сервера отзывает его credentials. Ротация и отзыв выполняются backend, новый файл токена устанавливается локально.
- Проверять схему и размеры. Размер тела до 16 KiB, `version=1`, CPU и загрузка GPU от 0 до 100. Для RAM общий объём равен сумме занятого и доступного. Для диска сумма занятого и доступного не превышает общий объём. Занятая VRAM не превышает общий объём, если оба показания доступны. Время приёма хранить отдельно от времени агента.
- Не писать Authorization и тело запроса в логи. Применить rate limit на машину. Ответ не содержит команд или policy.

## Установка и привязка

Основной сценарий начинается в кабинете: пользователь выбирает сервер и разрешения. Backend создаёт короткоживущую одноразовую заявку установки, привязанную к пользователю и серверу. Один установочный комплект запускается либо через SSH после проверки host key, либо вручную владельцем.

Enrollment обменивает одноразовую заявку на machine credentials; установщик не должен получать общий секрет backend или сохранять пароль аккаунта. Одноразовые коды нельзя использовать как постоянный токен метрик. Текущая идентификация использует bearer-токен машины.

Установщик поддерживает enrollment и прежний режим готового machine-токена из файла. mTLS пока не реализован. Установку и удаление по SSH из кабинета выполняет backend Kladit; сам агент не принимает SSH-подключения. Долгоживущий bearer-токен, украденный с машины, позволяет отправлять метрики от её имени до отзыва; текущий transport не является proof-of-possession identity.


## Enrollment v1

Enrollment заменяет ручную передачу постоянного токена пользователю.

Владелец вызывает `POST /api/v1/servers/:id/agent-enrollment` с пользовательской сессией. Ответ 201: `{installCommand, expiresAt}`. Команда содержит одноразовый секрет и действительна 10 минут. Новая заявка отменяет предыдущую незавершённую; действующий агент работает до успешного обмена. `DELETE` этого маршрута отменяет только заявку. Отзыв агента отменяет также незавершённый enrollment; удаление сервера удаляет обе записи.

Установщик запускает `kladit-agent enroll --url https://HOST/api/v1/agent/enroll --directory PRIVATE_DIR`, передавая одноразовый секрет через stdin.

```http
POST /api/v1/agent/enroll
Authorization: Bearer <one-time-enrollment-token>
Content-Type: application/json

{"version":1}
```

Ответ 201 (не логировать):

```json
{"version":1,"machine_token":"<32 random bytes, base64url>","metrics_url":"https://HOST/api/v1/agent/metrics"}
```

401: токен неизвестен, просрочен, отозван или уже использован. 429: ограничение частоты. Backend блокирует запись сервера, проверяет TTL по своим часам, удаляет заявку и ротирует machine credential одной транзакцией. При конкурентных обменах успешен ровно один запрос. В БД только SHA-256 обоих секретов. Server/user не принимаются от агента.

Агент требует проверенный HTTPS без redirect/proxy и принимает metrics_url только того же origin. Ответ ограничен 4 KiB. Machine token записывается с mode 0600, существующие credentials не перезаписываются. Если ответ потерян или локальная запись не удалась, запрос не повторяется: пользователь создаёт новую заявку. Локальные policy/connection/token создаются установщиком, далее используется прежний `send` и systemd timer.

Ручной и SSH-bootstrap используют один `scripts/bootstrap.sh` из собранного комплекта. SSH передаёт тот же enrollment через stdin, не меняя API и жизненный цикл. SSH-доставку организует backend Kladit с проверкой host key; отдельный SSH transport в агенте не нужен. Bearer identity не является proof-of-possession.

Начиная с агента 0.4.0 каждая NVIDIA GPU передаёт опциональный `uuid` из `nvidia-smi`. Индекс не является устойчивой идентичностью. Без UUID доступна только live-телеметрия; backend не должен объединять историю разных карт по индексу. Остальные имена, единицы и частота snapshots не меняются.

## Opt-in Docker worker

A separate `worker` command/unit uses the application's outgoing Jobs sync v1 without
changing metrics or enrollment responses. For an allowed, non-draining worker,
`preflight_ok` now reflects the bounded local Docker/resource prerequisite check
before each sync; failure, denied policy and drain advertise false. The check runs
outside the local stop/timeout observer. It does not grant a start permit or replace
per-job/GPU checks. Enable execution only after checking the intended backend, Docker, NVIDIA hardware
and host-reboot recovery. Local policy, private journal, execution/logs/
results/maintenance contracts: [WORKER.md](WORKER.md).

[Queue readiness](WORKER.md#queue-readiness) uses optional capability strings in
the same request. Check the current sync for both `jobs.queue.v1` and
`jobs.queue.idle.v1` before assigning queued work. A normal, non-draining sync
also advertises exactly one `jobs.arch.amd64.v1` or `jobs.arch.arm64.v1`
capability for the worker build architecture; older backends ignore the string.
The response and assignment formats are unchanged.

## Worker pool capacity

An updated agent advertises `jobs.capacity.v1` in normal, non-draining mode. A backend
understanding the field may answer a clean idle sync of such an agent with
`capacity_requested: true`: pool mode enabled, worker ordinarily ready, no assignment
delivered and a live pool entry waiting for this target. A missing field means false;
an older backend ignores the capability string and never requests the block.

After such a response the agent may attach the optional `capacity` object to the next
suitable idle sync — current policy, successful preflight and an empty Current journal:
`arch` (`amd64`/`arm64`), `cpu_millis` the minimum of the policy quota and the available
processors, `memory_bytes` the minimum of the policy limit and RAM actually available
past the local threshold check, `timeout_seconds` the maximum allowed by policy and
Jobs, and `gpus`: at most 16 `{uuid, vendor, free_vram_bytes}` entries taken only from
the local worker allowlist. Values are safe integers; unreliable CPU/RAM data skips the
whole block and an oversized request drops it instead of exceeding the unchanged 16 KiB
limit. The request is valid only for the next suitable sync, is never stored on disk and
resets on delivery errors and drain. The block is never sent to an API that did not
request it: older APIs reject unknown fields with a permanent 400.

`gpus` reports NVIDIA (`GPU-…`, vendor `nvidia`), AMD (`AMD-…`, vendor `amd`) and
Intel (`INTEL-PCI-…`, vendor `intel`) cards. An NVIDIA/AMD card is included only when
it passes the same checks the runner applies before create and start: allowlist
membership, an unambiguous hardware identity (duplicated or missing identities are
skipped), resolved device availability, display-disabled and non-partitioned state,
zero utilization, used memory at or below the local idle threshold and no compute
processes (NVIDIA compute apps; AMD additionally through AMD-SMI with the supported
ROCm library version). `free_vram_bytes` is the card's currently free VRAM, total minus
used, as a nonnegative safe integer; unknown memory never becomes a permissive zero.
Intel cards require the explicit local `allow_intel_shared_gpu` opt-in — the same gate
as `jobs.gpu.intel.shared.v1` — and pass the runner's Intel resolution: a unique PCI
identity, disabled display connectors and verified DRM and character-device mappings.
Their `free_vram_bytes` is always `null`: shared devices expose no trustworthy
dedicated VRAM measurement, null never becomes a measured zero, is never read as
available bytes and never promises exclusivity; the `min_vram_bytes: 0` profile and
the per-job Intel preflight still gate execution.
GPU probes share a 10-second budget in the sync task. NVIDIA queries are batched.
AMD checks the library version once and verifies processes per card. A failed
per-card check excludes that card. A failed shared query excludes the affected
vendor. Before sending, the worker rechecks local execution permission and the
resource policy. If either changed, it withholds capacity and idle readiness for
this sync. The block carries no
policy details, paths, secret names, input IDs or utility text.

The block is advisory: the agent repeats the full per-job GPU preflight before create
and again before start, so a stale snapshot cannot bypass local checks. Fixtures cover
the parsing and selection logic; no NVIDIA/AMD/Intel hardware verification is part of
this step.

## AMD and attempt telemetry extension

AMD snapshots retain the existing GPU shape and use `AMD-<16 lowercase hex>`
from a nonzero unambiguous amdgpu hardware `unique_id`; missing identity is omitted.
NVIDIA indexes remain unchanged; appended AMD indexes are distinct within a
snapshot. Sysfs VRAM is already bytes, temperature is converted from millidegrees.
Missing sensors remain null. Deploy the compatible backend before the agent.

`jobs.gpu.amd.v1` is required for AMD create/start permits. For optional per-attempt
samples, `jobs.telemetry.v1` receives `telemetry_enabled: true` in sync; older
backends receive no new telemetry field. A sample carries `attempt_id`, `spec_hash`,
`assignment_token`, full `container_id`, UTC `collected_at`, nullable
`cpu_usage_cores`, `memory_used_bytes`, `memory_limit_bytes`. It is bound to the
authenticated server and generation, and only accepted for that running attempt.
The assignment token is transport authentication, not owner-visible telemetry.
Best-effort samples neither advance lifecycle sequence nor change ACK handling.
Stale, reordered and invalidly bound samples are ignored. See
[GPU support](GPU_SUPPORT.md) for semantics and release verification.

## Intel extension

Intel appends devices after NVIDIA/AMD, without changing NVIDIA indices. Optional
`driver` (`i915`/`xe`), `identity_kind` (`pci`) and `memory_kind`
(`shared`/`dedicated`/`unknown`) describe Intel readings. `uuid` carries the
server-local `INTEL-PCI-…` identity defined in [GPU support](GPU_SUPPORT.md#intel-i915-and-xe),
not a hardware serial. Missing identity never binds history or Jobs. Unavailable
utilization/VRAM/temperature remain null; shared system RAM is never VRAM.
Intel used VRAM stays null for i915 and Xe: successful queries can hide usage
without perfmon privileges, so a returned zero is not trusted as an idle counter.

`jobs.gpu.intel.shared.v1` is advertised only with the explicit local worker-policy
`allow_intel_shared_gpu: true`; selected IDs still require the local `gpus`
allowlist. Only this Intel profile accepts `min_vram_bytes: 0`, meaning no VRAM
headroom check or reservation. Positive Intel VRAM requirements currently fail
closed because trustworthy used VRAM is unavailable. NVIDIA/AMD retain positive
requirements and their existing preflight. Intel runtime/visibility variables are reserved. Optional
per-attempt CPU/RAM telemetry is unchanged; Intel GPU task usage is not reported.
Deploy the accepting backend before this agent. Old wire/configuration profiles
remain accepted; new Intel fields must not be sent to old backends.
