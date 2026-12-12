# Выпуск пакета

Пакет готов к публикации: `devDependencies` и peer-диапазон уже указывают на `umbot ^3.2.0`. Остаётся дождаться
публикации umbot 3.2.0 и обновить lockfile, потому что до неё `npm ci` не может разрешить версию из реестра.

## 1. Дождаться umbot 3.2.0

Контракты `IDeliveryDedup`, `ITurnQueue` и `bot.setCoordination` появились в umbot 3.2.0. Пока версия не
опубликована, `package-lock.json` ссылается на соседний checkout `file:../universal_bot-ts`, хотя
`package.json` уже требует `^3.2.0`.

## 2. Обновить lockfile после публикации

```bash
npm install                     # разрешит umbot ^3.2.0 из реестра и обновит package-lock.json
grep -n '"umbot"' package.json  # не должно остаться file:../universal_bot-ts
```

После этого CI (`.github/workflows/ci.yml`) сможет выполнить `npm ci` и запустит тесты на Node 20.20.2 и 24.

## 3. Проверки

```bash
npm ci
npm run build
npm test                        # unit + SQLite + диалект PostgreSQL (pg-mem)
npm run typecheck
npm run lint
npm run prettier:check
npm run test:coverage           # опционально; порог не задан
```

Интеграционные тесты используют `better-sqlite3` в памяти и `pg-mem` (диалект PostgreSQL) и не требуют сервера.
Отдельно стоит прогнать пакет на живых PostgreSQL и MySQL/MariaDB, вручную или в отдельном CI-джобе с сервисом.

## 4. Проверить содержимое пакета

```bash
npm pack --dry-run
```

В архив должны попасть только `dist`, `README.md`, `LICENSE.md`, `CHANGELOG.md` и `docs/`.
`tests/` в npm-пакет не входят.

## 5. Версия, тег, публикация

Версия первой публикации — `0.1.0`, она уже стоит в `package.json`. Перед тегом замените в `CHANGELOG.md`
строку `## [0.1.0] — в разработке` на `## [0.1.0] — <дата релиза>`: дату придумывать заранее нельзя.

```bash
git tag v0.1.0
git push origin main --tags
npm publish
```

## 6. После публикации

- После публикации добавить строку в реестр `src/docs/ecosystem.md` основного репозитория umbot: ссылки в
  `deployment.md`, README и JSDoc уже оставлены, пакет там помечен как готовящийся к публикации.
- Прогнать conformance-набор `runCoordinationConformance` из `umbot-redis-coordination` (он не зависит от
  Redis) против опубликованных провайдеров на PostgreSQL/MySQL.
- Проверить пакет на живом PostgreSQL и MySQL/MariaDB, при возможности — на реплике за балансировщиком.
