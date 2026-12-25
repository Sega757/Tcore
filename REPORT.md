# tcore — отчёт по доработке (база `09efbab` + README-коммиты, чистая база `978c6bc9`)

Дата первой редакции: 2026-12-24; пере-верификация на актуальном HEAD `4fa4281`: 2026-12-25.
Все изменения внесены поверх оверлея 0.2.0 с его полной уборкой.
Ограничения ТЗ соблюдены: FSM, Decimal-арифметика, write-ahead намерения и StartupReconcile
не переписаны; `PARTIALLY_FILLED` в `FINAL_STATUSES` и частичное исполнение OCO не тронуты
(UNVERIFIED до живого тестнета — R&D Трек 1).

> Примечание (2026-12-25): GitHub-HEAD продвинулся с `09efbab` до `4fa4281` — четыре коммита,
> меняющих только `README.md` (компактная версия с бейджами). Код не менялся. Дерево собрано
> заново из `4fa4281` + настоящие правки; README объединяет пользовательские бейджи с HEAD и
> полную документацию харденинга. Мёртвые артефакты оверлея (`validation_fixture/`,
> `MANIFEST.sha256`, `SOURCE_AND_VERIFICATION.md`, `LICENSE_NOTICE.md`), оставшиеся в HEAD,
> удалены повторно. Прогон проверок выполнен заново на собранном дереве — см. Этап 4.
>
> Точечный аудит (2026-12-25, v0.2.2): фиксы риск-леджера на путях reconcile (ABANDON/ADOPT/
> MARK_CLOSED через RiskSettlementService), нормализация degrade-причин в аудите
> (FEED:* -> FEED_UNAVAILABLE), приоритет кодов RECONCILE_FAILED_*, фильтр исполненных
> ордеров и per-attempt учёт в emergency-close, проверка обеих ног OCO при неизвестном исходе,
> один wall-clock отсчёт на транзакцию, синхронизация документации. Детали — CHANGELOG [0.2.2].

## Этап 1. Уборка оверлея 0.2.0

| Действие | Файлы |
|---|---|
| Удалены артефакты | `validation_fixture/`, `docs/hardening/`, `MANIFEST.sha256`, `SOURCE_AND_VERIFICATION.md`, `LICENSE_NOTICE.md` |
| Восстановлены из `978c6bc9` | докстринги `src/tcore/**/__init__.py` (4 файла), базовый `README.md` (далее переписан честно) |
| Переписаны для автономного проекта | `CHANGELOG.md`, `CONTRIBUTING.md`, `SECURITY.md` (описывали «overlay», а не репозиторий) |
| Добавлен | `.gitignore` (кэши, egg-info, sqlite/wal/lock, .env) |

Мёртвых модулей не осталось: каждый оверлей-модуль подключён к рантайму (см. Этапы 2–3).

## Этап 2. Базовые правки аудита + исправление трёх багов прошлого патча

1. **Монотонные часы (TCORE-AUD-1.12)** — `ClockPort.monotonic_ms()`; тик штампуется
   `received_monotonic_ms` в момент парсинга сокета (`ws.py` → `mapping.parse_book_ticker`);
   свежесть через `domain/timing.is_stale`; дедлайн паузы 429 в `coordinator.note_rate_limit`
   переведён с настенных часов на монотонные. Тест: скачок wall-clock на час не «оживляет» тик.
2. **Индексы SQLite (TCORE-AUD-1.13/1.9)** — полный `order_journal(status)` (частичный индекс
   не обслуживает запрос с параметром — доказано тестом `EXPLAIN QUERY PLAN` с подстановкой
   `?`, план: `SEARCH … USING INDEX ix_order_journal_status`), плюс `decision_audit_log(ts_ms)`.
3. **flock (TCORE-AUD-1.7)** — файл блокировки открывается `os.open(O_CREAT|O_RDWR)` до захвата
   (без `w`), права 0600, PID пишется ТОЛЬКО после успешного захвата: тест подтверждает, что PID
   первого процесса цел после отказа второго. `:memory:`-базы пропускают файловый лок; импорт
   `fcntl`/`msvcrt` кроссплатформенный (importlib, без падений на Windows). Дублей модуля нет —
   одна реализация в `infrastructure/single_instance.py`, подключена в `Runner.open/close`.
4. **Ошибки и зависимости (TCORE-AUD-1.6/1.8/1.10)** — `ExchangeGeoBlockedError` на HTTP 451
   (halts, свой пункт runbook); `RECONCILE_FAILED` разделён на `_EXCHANGE/_STORAGE/_DOMAIN`;
   `yarl>=1.9,<2` прописан явно в `pyproject.toml`.
5. **Проактивные лимиты (TCORE-AUD-1.2)** — аудит `rate_limit.py` чистый (вес IP и счётчик
   ордеров аккаунта отдельно, монотонные дедлайны, Decimal) → подключён: REST-клиент кормит
   `RateLimitBudget` заголовками `X-MBX-USED-*` каждого ответа и 429-паузами; при старте лимиты
   читаются из `exchangeInfo.rateLimits` (fail-closed при отсутствии); координатор деградирует
   entries ДО получения 429. Попутно исправлены ruff/mypy-дефекты самого модуля.

## Этап 3. AccountRiskGate (TCORE-AUD-1.1, Critical)

- **Атомарное резервирование**: OPEN-резервация коммитится в той же транзакции, что
  `PENDING_BUY + ENTRY INTENT + decision audit` (`insert_position_with_intent(..., risk=...)`);
  раздельный шаг «сначала резервация, потом позиция» устранён — краш не оставляет ни сироту без
  позиции, ни живой позиции без резерва (тест «crash before send»).
- **Атомарный фикс realized PnL на обоих путях закрытия**: `sync_protected` (закрытие по OCO-ноге)
  и `EmergencyCloseUseCase` (рыночный выход) закрывают позицию и селят PnL одной транзакцией
  (`update_position_with_settlement`); ABANDONED/DUST освобождают резерв одной транзакцией
  (`update_position_with_release`).
- **Decimal без строковых сравнений чисел**: все деньги — canonical Decimal text, суммы в Python
  Decimal; settle-идемпотентность сравнивает Decimal, а не строки.
- **Чистый read-метод**: `AccountRiskGate.snapshot(quote_asset, now_wall_ms)` → `RiskSnapshot`
  (PnL дня, открытая экспозиция, число позиций, хедрумы, флаг breach, `as_json()`) — готово для
  локальной веб-панели.
- **Fail-closed на неценимой комиссии**: комиссия в третьем активе (BNB) без quote-valuation →
  `RISK_SETTLEMENT_UNPRICED` + HALT, резервация остаётся OPEN для оператора; при недоступности
  fills → `RISK_SETTLEMENT_UNAVAILABLE`. Ложные «молчаливые» PnL исключены.
- **Конфиг**: обязательный блок `account_risk` в params.json (конверты exposure 10–10000,
  daily loss 5–2000, positions 1–50); `RiskLimits` валидируется fail-fast.
- **Реconcile при старте**: сироты (нет позиции) и ABANDONED освобождаются; CLOSED/DUST с OPEN —
  `RISK_LEDGER`-halt (runbook).

## Этап 4. Проверки (финальный прогон на полном дереве)

| Проверка | Результат |
|---|---|
| `pytest` | **476 passed, 0 failed** (457 после v0.2.1 + 19 новых проверок точечного аудита: риск-леджер на путях reconcile, коды останова, normalize_reject_code, emergency per-attempt, OCO-ноги, order_list_id) |
| `ruff check src tests` | All checks passed |
| `ruff format --check src tests` | All files already formatted (ruff 0.17.8) |
| `mypy --strict` | Success: no issues found in 45 source files |
| `benchmark-s2` (3 × 500 итераций, финальное дерево, 2026-12-25) | fsync p50 0.109–0.111 / p95 0.131–0.144 / p99 0.220–0.315 / max ≤ 25.9 ms; hot path p50 0.839–0.863 / p95 0.971–1.056 / p99 1.153–2.210 / max ≤ 14.4 ms — гейт (b) p99 ≤ 20 ms пройден с запасом; hot path включает admission-gate и release |

## Изменённые файлы (105 файлов, +2384/−842 относительно фактического HEAD `4fa4281`; точечный аудит v0.2.2 — 19 файлов всего (14 код+тесты: +505/−36; 5 доки/конфиг: +71/−19))

- **Новые**: `src/tcore/application/risk_settlement.py`, `tests/application/test_risk_integration.py`,
  `tests/infrastructure/test_schema_indexes.py`, `.gitignore`.
- **Переработаны (ключевые)**: `application/{account_risk,coordinator,emergency_close,errors,ports,process_tick,startup_reconcile}.py`,
  `infrastructure/{account_risk_repo,clock,config,rate_limit,schema.sql,single_instance,sqlite_repo}.py`,
  `infrastructure/binance/{mapping,rest,ws}.py`,
  `presentation/{benchmark,operator,runner,settings}.py`, `sim/exchange.py`.
- **Тесты**: `tests/application/{fakes,test_account_risk_gate,test_coordinator,…}.py`,
  `tests/e2e/harness.py`, `tests/infrastructure/{fake_binance,test_binance_rest,test_binance_ws,test_single_instance}.py`.
- **Удалены**: см. Этап 1.
- **Документы**: `README.md` (архитектура, инварианты, runbook: EXCHANGE_GEOBLOCKED,
  RISK_LEDGER, RISK_SETTLEMENT_*, RECONCILE_FAILED_*; честные open items), `CHANGELOG.md`,
  `CONTRIBUTING.md`, `SECURITY.md`, `config/params.example.json` (+`account_risk`).

## Честные ограничения

- Живые прогоны S3/S4 на testnet не выполнялись (нет сетевого доступа из рабочего окружения).
- Не трогались по ТЗ: `PARTIALLY_FILLED` в `FINAL_STATUSES`, частичное исполнение OCO, AccountRiskGate
  по пересечению base_asset (BTCUSDT/BTCUSDC) — это следующий заход (Треки 1 и 5).
- PnL частично закрытой (dust-остаток после emergency) позиции консервативно завышает убыток —
  задокументировано в docstring `realized_pnl_quote`.
- `exchangeInfo` (фильтры и rateLimits) загружается один раз при старте; runtime-обновления нет —
  R&D Трек 1 (долгий процесс может пропустить обновление фильтров).
