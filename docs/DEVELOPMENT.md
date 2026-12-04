# Разработка Kladit Agent

Пользовательская установка описана в [README](../README.md).
Правила работы с кодом — в [AGENTS.md](../AGENTS.md).

## Сборка

Нужен Go не ниже версии из [go.mod](../go.mod), с актуальными исправлениями.
Агент рассчитан на Linux; в Go-модуле нет внешних зависимостей.

```sh
CGO_ENABLED=0 go build -o bin/kladit-agent ./cmd/kladit-agent
./bin/kladit-agent version
```

Обычная сборка показывает `dev`. Стабильную версию при упаковке задаёт
Git-тег через linker flags; менять версию в Go-файле не нужно.

## Проверки

Из корня репозитория:

```sh
gofmt -l cmd internal
go test -race ./...
go vet ./...
for script in scripts/*.sh; do sh -n "$script"; done
```

Проверки упаковки на Linux amd64:

```sh
sh scripts/package.sh /tmp/kladit-bundles https://kladit.example/agent/v99.0.0 v99.0.0
sh scripts/check-package.sh /tmp/kladit-bundles 99.0.0
```

Для race-тестов нужен поддерживаемый нативный toolchain с C-компилятором;
релизный бинарник собирается без CGO. Полный набор проверок определён в
[CI workflow](../.github/workflows/ci.yml): он также проверяет Docker,
systemd, установку, обновление, удаление и старые установки.

`tests/update-systemd.sh` и `tests/worker-systemd.sh` требуют подготовленного
одноразового Linux-хоста с root. Не запускайте их на пользовательской машине.
GPU-фикстуры и CPU Docker-тесты не заменяют проверку на реальном NVIDIA-хосте
и проверку восстановления после перезагрузки.

## Выпуск релиза

Эти действия предназначены для сопровождающего репозиторий.
Push в ветку и PR ничего не публикуют.

1. Включите **Settings → General → Releases → Enable release immutability**.
2. Слейте проверенные изменения в `main` и дождитесь успешного CI.
3. Создайте новый стабильный тег `vMAJOR.MINOR.PATCH` на выбранном коммите
   `main` и отправьте его в GitHub. Не используйте существующий тег.
4. Проверьте [release workflow](../.github/workflows/release.yml)
   и опубликованные файлы. Workflow должен подтвердить immutable-статус.

Допустим только канонический стабильный тег без ведущих нулей, prerelease
и build metadata. `scripts/package.sh OUTPUT_DIR HTTPS_BUNDLE_BASE TAG`
требует совпадения последнего сегмента bundle URL с тегом и задаёт
одну версию бинарникам Linux amd64/arm64.

Релиз содержит пять файлов: архив и SHA-256 для каждой архитектуры
и общий `install.sh`. Проверка комплекта запускает amd64 CLI, проверяет
версию, build metadata и контрольные суммы. Arm64-бинарник в этом шаге
на amd64 не исполняется.

Workflow сначала создаёт draft с полным комплектом, затем публикует его.
Существующий релиз не перезаписывается. При прерванной загрузке удаляйте
только незавершённый draft перед повтором. Опубликованные теги и assets
не меняйте; исправления выпускаются новым тегом.
Workflow берётся из коммита тега: повтор старого workflow не доставляет новый код.

## Подключение к своему Kladit

Backend использует `PUBLIC_URL` для enrollment и `AGENT_INSTALLER_URL`
для versioned URL опубликованного `install.sh`. До включения новой версии
проверьте совместимость backend с [Agent API](PROTOCOL.md) и
[Jobs-контрактами](WORKER.md).

## Устройство воркера

Единый `internal/worker` разделяет supervisor, переходы состояний, приватный
журнал, Docker transport, проверку профиля контейнера, логи и результаты.
Контракты и ограничения описаны в [WORKER.md](WORKER.md); CLI подключается
в `cmd/kladit-agent`. Не добавляйте слои или зависимости ради структуры.
