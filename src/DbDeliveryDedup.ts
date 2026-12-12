import { randomUUID } from 'node:crypto';
import type { Knex } from 'knex';
import type {
    IAckEarly,
    IDeliveryDedup,
    IDeliveryHandle,
    IDeliveryResponse,
    IDuplicateDelivery,
    IPlatformAdapter,
    TDeliveryAcceptance,
    TRunResult,
} from 'umbot';
import {
    canCancelQueries,
    isUniqueViolation,
    pollDelay,
    sleepUnlessAborted,
    withCommandTimeout,
    wrapCoordinationError,
} from './db';
import { CoordinationUnavailableError } from './errors';
import { boundedLabel, hashCoordinationBody, hashCoordinationKey } from './keys';
import {
    assertPositiveInteger,
    type ICoordinationLogger,
    type IDbCoordinationOptions,
    resolveScope,
    resolveTablePrefix,
    type TCoordinationFailurePolicy,
    validateBaseOptions,
} from './options';
import {
    coordinationTableNames,
    ensureCoordinationSchema,
    type ICoordinationTables,
} from './schema';

/**
 * Опции дедупликации доставок.
 */
export interface IDbDeliveryDedupOptions extends IDbCoordinationOptions {
    /**
     * Сколько помнится доставка после завершения, мс. Платформы повторяют
     * доставку через секунды или минуты; час покрывает эти повторы.
     * @default 3600000
     */
    ttlMs?: number;
    /**
     * Сколько живёт запись, пока идёт обработка, мс. Страховка от падения
     * процесса: без `finish()` запись иначе блокировала бы повтор на всё
     * окно TTL. Если обработчик может идти дольше, увеличьте значение.
     * @default 60000
     */
    processingTtlMs?: number;
    /**
     * Предел размера раннего ack, байт. Слишком большой ack не сохраняется
     * (предупреждение в лог), повтор дождётся исхода. `0` — не сохранять ack;
     * больше 65535 (предел TEXT в MySQL/MariaDB) не принимается.
     * @default 8192
     */
    ackMaxBytes?: number;
    /**
     * Предел размера сохранённого ответа платформы, байт. Ответ больше
     * предела не сохраняется: ожидающие повторы получат `503`, а следующий
     * `accept` обработает доставку заново. Не больше 65535 — предел TEXT
     * в MySQL/MariaDB.
     * @default 65535
     */
    responseMaxBytes?: number;
    /**
     * Базовая пауза опроса исхода доставки, мс.
     * @default 50
     */
    pollIntervalMs?: number;
    /**
     * Разброс паузы опроса, мс: фактическая пауза `[pollIntervalMs, pollIntervalMs + pollJitterMs)`.
     * @default 50
     */
    pollJitterMs?: number;
}

const DEFAULT_TTL_MS = 60 * 60 * 1000;
const DEFAULT_PROCESSING_TTL_MS = 60 * 1000;
const DEFAULT_ACK_MAX_BYTES = 8 * 1024;
/**
 * Предел TEXT в MySQL/MariaDB (65 535 байт). Колонки ack/response — `text`,
 * поэтому большее значение вставить нельзя; предел одинаков для всех СУБД.
 */
const MAX_TEXT_BYTES = 65_535;
const DEFAULT_RESPONSE_MAX_BYTES = MAX_TEXT_BYTES;
const DEFAULT_POLL_INTERVAL_MS = 50;
const DEFAULT_POLL_JITTER_MS = 50;
/** Предел ожидающих повторов одной доставки; как в in-memory реализации. */
const MAX_DELIVERY_WAITERS = 16;

/** Дескриптор этой реализации: токен отличает запись от чужого `IDeliveryHandle`. */
interface IDbDeliveryHandle extends IDeliveryHandle {
    readonly token: string;
}

/** Состояние записи доставки в БД. */
interface IDeliveryState {
    readonly token: string;
    readonly state: string;
    readonly ack: string | null;
    readonly response: string | null;
    readonly expiresAt: number | string;
}

/** Строка таблицы доставок. */
interface IDeliveryRow {
    readonly scope: string;
    readonly k: string;
    readonly platform: string;
    readonly token: string;
    readonly state: string;
    readonly ack: string | null;
    readonly response: string | null;
    readonly expires_at: number | string;
}

/** Ключ строки доставки. */
interface IDeliveryKey {
    readonly scope: string;
    readonly k: string;
    readonly platform: string;
}

/**
 * Дедупликация доставок вебхуков в реляционной БД.
 *
 * Реализует {@link IDeliveryDedup} для нескольких инстансов: первая доставка
 * занимает строку по первичному ключу, повтор ждёт её исхода или раннего ack.
 * После успеха строка остаётся на окно `ttlMs`, после сбоя удаляется.
 *
 * Строка: `token` (fencing-токен), `state` (`p` — обработка, `d` — готово,
 * `u` — ответ невоспроизводим), `ack` (JSON раннего ack), `response` (JSON
 * ответа платформы). Пока идёт обработка, строка живёт `processingTtlMs`:
 * упавший процесс не блокирует повтор на час, но обработчик длиннее этого
 * окна может пересечься с повтором.
 *
 * @example
 * ```ts
 * import knex from 'knex';
 * import { DbDeliveryDedup } from 'umbot-db-coordination';
 *
 * const db = knex({ client: 'pg', connection: process.env.DATABASE_URL });
 * const bot = new Bot();
 * bot.setCoordination({
 *     deliveryDedup: new DbDeliveryDedup(db, { failurePolicy: 'fail-closed' }),
 * });
 * ```
 */
export class DbDeliveryDedup implements IDeliveryDedup {
    readonly #knex: Knex;
    readonly #scope: string;
    readonly #tablePrefix: string;
    readonly #tables: ICoordinationTables;
    readonly #failurePolicy: TCoordinationFailurePolicy;
    readonly #commandTimeoutMs: number;
    readonly #ttlMs: number;
    readonly #processingTtlMs: number;
    readonly #ackMaxBytes: number;
    readonly #responseMaxBytes: number;
    readonly #pollIntervalMs: number;
    readonly #pollJitterMs: number;
    readonly #closeClient: boolean;
    readonly #autoCreateTables: boolean;
    readonly #cleanupIntervalMs: number;
    readonly #canCancel: boolean;
    readonly #logger: ICoordinationLogger | undefined;
    /** Ожидающие повторы: платформа → ключ доставки → число. */
    readonly #waiters = new Map<string, Map<string, number>>();
    /** Обещание создания схемы: общее для параллельных запросов. */
    #schemaReady: Promise<void> | null = null;
    /** Таймер очистки истёкших записей. */
    #cleanupTimer: NodeJS.Timeout | null = null;
    /** Очистка уже идёт: новый тик не должен копить запросы. */
    #cleanupInFlight = false;
    /** Об ошибке очистки предупреждаем один раз до следующего успеха. */
    #cleanupWarned = false;
    /** О предупреждении о слишком большом ack сообщаем один раз за процесс. */
    #warnedAckSize = false;
    /** О слишком большом или несериализуемом ответе сообщаем один раз за процесс. */
    #warnedResponse = false;

    /**
     * @param knex Экземпляр Knex (общий с очередью, адаптером БД или отдельный)
     * @param options Опции; `failurePolicy` обязательна
     */
    constructor(knex: Knex, options: IDbDeliveryDedupOptions) {
        validateBaseOptions(options);
        assertKnex(knex);
        this.#knex = knex;
        this.#scope = resolveScope(options.scope);
        this.#tablePrefix = resolveTablePrefix(options.tablePrefix);
        this.#tables = coordinationTableNames(this.#tablePrefix);
        this.#failurePolicy = options.failurePolicy;
        this.#commandTimeoutMs = options.commandTimeoutMs ?? 2000;
        this.#ttlMs = options.ttlMs ?? DEFAULT_TTL_MS;
        this.#processingTtlMs = options.processingTtlMs ?? DEFAULT_PROCESSING_TTL_MS;
        this.#ackMaxBytes = options.ackMaxBytes ?? DEFAULT_ACK_MAX_BYTES;
        this.#responseMaxBytes = options.responseMaxBytes ?? DEFAULT_RESPONSE_MAX_BYTES;
        this.#pollIntervalMs = options.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS;
        this.#pollJitterMs = options.pollJitterMs ?? DEFAULT_POLL_JITTER_MS;
        this.#closeClient = options.closeClient ?? false;
        this.#autoCreateTables = options.autoCreateTables ?? true;
        this.#cleanupIntervalMs = options.cleanupIntervalMs ?? 60_000;
        this.#canCancel = canCancelQueries(knex);
        this.#logger = options.logger;
        assertPositiveInteger('ttlMs', this.#ttlMs);
        assertPositiveInteger('processingTtlMs', this.#processingTtlMs);
        assertPositiveInteger('ackMaxBytes', this.#ackMaxBytes, 0);
        assertPositiveInteger('responseMaxBytes', this.#responseMaxBytes);
        assertTextLimit('ackMaxBytes', this.#ackMaxBytes);
        assertTextLimit('responseMaxBytes', this.#responseMaxBytes);
        assertPositiveInteger('pollIntervalMs', this.#pollIntervalMs);
        assertPositiveInteger('pollJitterMs', this.#pollJitterMs, 0);
    }

    /**
     * Создаёт недостающие таблицы и запускает очистку истёкших записей.
     * Вызывать явно не обязательно: провайдер делает это при первом запросе.
     * @returns Промис готовности схемы
     */
    async ready(): Promise<void> {
        await this.#ensureReady();
    }

    /**
     * Регистрирует доставку вебхука. Ключ — ID от адаптера, если подпись
     * проверяется, иначе хэш тела запроса (как во встроенной реализации).
     *
     * @param adapter Адаптер платформы
     * @param query Разобранное тело запроса
     * @param body Тело запроса в исходном виде
     * @param signal Сигнал отключения клиента (или ленивая фабрика)
     * @returns Дескриптор доставки, готовый ответ повтора или `null`
     */
    async accept(
        adapter: IPlatformAdapter,
        query: unknown,
        body: string | object,
        signal?: AbortSignal | (() => AbortSignal),
    ): Promise<TDeliveryAcceptance> {
        let key: string;
        try {
            const id = adapter.getDeliveryId?.(query);
            if (id === null || id === undefined || id === '') {
                return null;
            }
            key = adapter.isSignatureCheckEnabled?.() === true ? String(id) : hashBody(body);
        } catch {
            // Ошибка адаптера не должна мешать обработке запроса.
            return null;
        }
        return await this.#acceptKey(adapter, adapter.platformName, key, signal);
    }

    /**
     * Регистрирует логическое событие batch-конверта. Без проверенной подписи
     * ключ — хэш содержимого события, а не общего конверта.
     *
     * @param adapter Адаптер платформы
     * @param event Логическое событие конверта
     * @param signal Сигнал отключения клиента
     * @returns Дескриптор события, готовый ответ повтора или `null`
     */
    async acceptEvent(
        adapter: IPlatformAdapter,
        event: string | object,
        signal?: AbortSignal | (() => AbortSignal),
    ): Promise<TDeliveryAcceptance> {
        try {
            if (adapter.isSignatureCheckEnabled?.() === true) {
                return await this.accept(adapter, event, event, signal);
            }
            return await this.#acceptKey(adapter, adapter.platformName, hashBody(event), signal);
        } catch {
            return null;
        }
    }

    /**
     * Сохраняет ранний ack. Повторы получат тот же протокольный ответ;
     * запись продлевается до общего окна, чтобы повтор не запустил логику заново.
     *
     * @param delivery Дескриптор доставки
     * @param ack Разрешённое раннее подтверждение
     */
    async setDeliveryAck(delivery: IDeliveryHandle | null, ack: IAckEarly): Promise<void> {
        if (!isOwnDelivery(delivery)) {
            return;
        }
        const serialized = this.#serializeAck(ack);
        if (serialized === null) {
            return;
        }
        await this.#ensureReady();
        const key = this.#deliveryKey(delivery.platform, delivery.key);
        const updated = await this.#call('сохранение раннего ack', () =>
            this.#knex(this.#tables.deliveries)
                .where({ scope: key.scope, k: key.k, token: delivery.token })
                .update({ ack: serialized, expires_at: Date.now() + this.#ttlMs }),
        );
        this.#warnIfNotOwned(updated);
    }

    /**
     * Сообщает исход обработки. `processed: false` удаляет запись, чтобы
     * повтор выполнился заново. Успешный исход сохраняет ответ платформы:
     * повтор content-протокола получит то же тело, а не `200 ok`.
     *
     * `response`: `undefined` — ответ не передан, считать его `200 ok`;
     * `null` или ответ больше `responseMaxBytes` — ожидающие повторы получат
     * `503` (как во встроенной реализации), а следующий `accept` обработает
     * доставку заново.
     *
     * @param delivery Дескриптор доставки
     * @param processed `false` — сбой сервера
     * @param response Ответ, отправленный платформе; `null` — сохранить нельзя
     */
    async finish(
        delivery: IDeliveryHandle | null,
        processed: boolean,
        response?: IDeliveryResponse | null,
    ): Promise<void> {
        if (!isOwnDelivery(delivery)) {
            return;
        }
        await this.#ensureReady();
        const key = this.#deliveryKey(delivery.platform, delivery.key);
        if (!processed) {
            await this.#forget(key, delivery.token, 'сохранение исхода доставки');
            return;
        }
        if (response === null) {
            await this.#markUnreplayable(key, delivery.token);
            return;
        }
        let serialized: string | null = null;
        if (response !== undefined) {
            serialized = this.#serializeResponse(response);
            if (serialized === null) {
                await this.#markUnreplayable(key, delivery.token);
                return;
            }
        }
        const updated = await this.#call('сохранение исхода доставки', () =>
            this.#knex(this.#tables.deliveries)
                .where({ scope: key.scope, k: key.k, token: delivery.token })
                .update({ state: 'd', response: serialized, expires_at: Date.now() + this.#ttlMs }),
        );
        this.#warnIfNotOwned(updated);
    }

    /**
     * Освобождает таймер очистки и соединение, если клиент создан этим
     * провайдером (`closeClient: true`).
     */
    async destroy(): Promise<void> {
        if (this.#cleanupTimer !== null) {
            clearInterval(this.#cleanupTimer);
            this.#cleanupTimer = null;
        }
        if (!this.#closeClient) {
            return;
        }
        try {
            await withCommandTimeout(
                this.#knex.destroy(),
                this.#commandTimeoutMs,
                'закрытие соединения с БД',
            );
        } catch (error) {
            this.#logWarn('DbDeliveryDedup: соединение с БД закрыто принудительно.', { error });
        }
    }

    /**
     * Принимает доставку по готовому ключу.
     * @param adapter Адаптер платформы
     * @param platform Платформа
     * @param key Ключ доставки
     * @param signal Сигнал отключения клиента
     * @returns Дескриптор, ответ повтора или `null`
     */
    async #acceptKey(
        adapter: IPlatformAdapter,
        platform: string,
        key: string,
        signal?: AbortSignal | (() => AbortSignal),
    ): Promise<TDeliveryAcceptance> {
        try {
            await this.#ensureReady();
        } catch (error) {
            return this.#acceptUnavailable(adapter, error);
        }
        const token = randomUUID();
        let registered: boolean;
        try {
            registered = await this.#register(platform, key, token);
        } catch (error) {
            return this.#acceptUnavailable(adapter, error);
        }
        if (registered) {
            const handle: IDbDeliveryHandle = { platform, key, token };
            return handle;
        }
        return await this.#waitAsDuplicate(adapter, platform, key, signal);
    }

    /**
     * Ждёт исхода, ограничивая число ожидающих одной доставки. Сверх предела
     * повтор получает `503`: иначе поток ретраев неограниченно удерживает
     * соединения и нагружает БД опросом (как `MAX_DELIVERY_WAITERS` в ядре).
     * @param adapter Адаптер платформы
     * @param platform Платформа
     * @param key Ключ доставки
     * @param signal Сигнал отключения клиента
     * @returns Ответ повтора или дескриптор захваченной доставки
     */
    async #waitAsDuplicate(
        adapter: IPlatformAdapter,
        platform: string,
        key: string,
        signal?: AbortSignal | (() => AbortSignal),
    ): Promise<TDeliveryAcceptance> {
        const count = this.#addWaiter(platform, key);
        if (count > MAX_DELIVERY_WAITERS) {
            this.#removeWaiter(platform, key);
            return {
                duplicate: true,
                respond: { statusCode: 503, body: 'Service Unavailable' },
            };
        }
        try {
            return await this.#waitDuplicate(adapter, platform, key, signal);
        } finally {
            this.#removeWaiter(platform, key);
        }
    }

    /**
     * Ждёт исхода уже принятой доставки. Запись исчезла (сбой или TTL) —
     * повтор пытается занять строку и обработать доставку сам.
     * @param adapter Адаптер платформы
     * @param platform Платформа
     * @param key Ключ доставки
     * @param signal Сигнал отключения клиента
     * @returns Ответ повтора или дескриптор захваченной доставки
     */
    async #waitDuplicate(
        adapter: IPlatformAdapter,
        platform: string,
        key: string,
        signal?: AbortSignal | (() => AbortSignal),
    ): Promise<TDeliveryAcceptance> {
        const abortSignal = typeof signal === 'function' ? signal() : signal;
        let warnedAck = false;
        for (;;) {
            if (abortSignal?.aborted) {
                return { duplicate: true, respond: null };
            }
            let state: IDeliveryState | null;
            try {
                state = await this.#readState(platform, key);
            } catch (error) {
                return this.#waitUnavailable(adapter, error);
            }
            if (state === null || Number(state.expiresAt) <= Date.now()) {
                // Строки нет или её lease/TTL истёк: повтор забирает доставку,
                // не дожидаясь cleanup (cleanupIntervalMs может быть 0).
                const token = randomUUID();
                try {
                    if (await this.#register(platform, key, token)) {
                        const handle: IDbDeliveryHandle = { platform, key, token };
                        return handle;
                    }
                } catch (error) {
                    return this.#waitUnavailable(adapter, error);
                }
                // Строку занял другой ожидающий: читаем состояние на следующей паузе.
                await sleepUnlessAborted(
                    pollDelay(this.#pollIntervalMs, this.#pollJitterMs),
                    abortSignal,
                );
                continue;
            }
            if (state.ack !== null) {
                const response = parseStoredResponse(state.ack);
                if (response !== null) {
                    return { duplicate: true, respond: response };
                }
                if (!warnedAck) {
                    warnedAck = true;
                    this.#logWarn('DbDeliveryDedup: сохранённый ранний ack повреждён.');
                }
            }
            if (state.state === 'u') {
                // Ответ невоспроизводим: как во встроенной реализации, повтор
                // получает 503, а следующий accept обработает доставку заново.
                return {
                    duplicate: true,
                    respond: { statusCode: 503, body: 'Service Unavailable' },
                };
            }
            if (state.state === 'd') {
                if (state.response !== null) {
                    const response = parseStoredResponse(state.response);
                    if (response !== null) {
                        return { duplicate: true, respond: response };
                    }
                    this.#logWarn('DbDeliveryDedup: сохранённый ответ доставки повреждён.');
                }
                return { duplicate: true, respond: { statusCode: 200, body: 'ok' } };
            }
            await sleepUnlessAborted(
                pollDelay(this.#pollIntervalMs, this.#pollJitterMs),
                abortSignal,
            );
        }
    }

    /**
     * Занимает строку доставки, если она свободна или её lease истёк. После
     * тайм-аута запрос мог выполниться: проверяем, не наш ли токен в строке.
     * @param platform Платформа
     * @param key Ключ доставки
     * @param token Fencing-токен доставки
     * @returns true — строка создана или занята этим вызовом
     */
    async #register(platform: string, key: string, token: string): Promise<boolean> {
        const now = Date.now();
        const row = this.#deliveryKey(platform, key);
        const expiresAt = now + this.#processingTtlMs;
        try {
            const updated = await this.#call('регистрация доставки', () =>
                this.#knex(this.#tables.deliveries)
                    .where({ scope: row.scope, k: row.k })
                    .andWhere((builder) => {
                        builder.where('expires_at', '<=', now).orWhere('state', 'u');
                    })
                    .update({
                        token,
                        state: 'p',
                        ack: null,
                        response: null,
                        expires_at: expiresAt,
                    }),
            );
            if (Number(updated) > 0) {
                return true;
            }
            try {
                const insert = this.#knex(this.#tables.deliveries).insert({
                    scope: row.scope,
                    k: row.k,
                    platform: row.platform,
                    token,
                    state: 'p',
                    ack: null,
                    response: null,
                    expires_at: expiresAt,
                });
                await withCommandTimeout(
                    this.#applyQueryTimeout(insert),
                    this.#commandTimeoutMs,
                    'регистрация доставки',
                );
                return true;
            } catch (error) {
                if (isUniqueViolation(error)) {
                    return false;
                }
                throw wrapCoordinationError('регистрация доставки', error);
            }
        } catch (error) {
            if (error instanceof CoordinationUnavailableError && error.timeout) {
                try {
                    const state = await this.#readState(platform, key);
                    if (state?.token === token) {
                        return true;
                    }
                } catch {
                    // Исходная ошибка важнее: БД по-прежнему недоступна.
                }
            }
            throw error;
        }
    }

    /**
     * @param platform Платформа
     * @param key Ключ доставки
     * @returns Токен, состояние, ранний ack, ответ и TTL строки или `null`
     */
    async #readState(platform: string, key: string): Promise<IDeliveryState | null> {
        const row = this.#deliveryKey(platform, key);
        const selected = await this.#call('чтение состояния доставки', () =>
            this.#knex<IDeliveryRow>(this.#tables.deliveries)
                .select('token', 'state', 'ack', 'response', 'expires_at')
                .where({ scope: row.scope, k: row.k })
                .first(),
        );
        if (selected === undefined) {
            return null;
        }
        return {
            token: selected.token,
            state: selected.state,
            ack: selected.ack ?? null,
            response: selected.response ?? null,
            expiresAt: selected.expires_at,
        };
    }

    /**
     * Удаляет запись доставки, чтобы повтор обработал её заново.
     * @param row Ключ строки
     * @param token Fencing-токен доставки
     * @param label Описание операции
     */
    async #forget(row: IDeliveryKey, token: string, label: string): Promise<void> {
        const deleted = await this.#call(label, () =>
            this.#knex(this.#tables.deliveries).where({ scope: row.scope, k: row.k, token }).del(),
        );
        this.#warnIfNotOwned(deleted);
    }

    /**
     * Помечает ответ невоспроизводимым: ожидающие получат `503`, следующий
     * `accept` займёт строку заново.
     * @param row Ключ строки
     * @param token Fencing-токен доставки
     */
    async #markUnreplayable(row: IDeliveryKey, token: string): Promise<void> {
        const updated = await this.#call('сброс невоспроизводимого ответа', () =>
            this.#knex(this.#tables.deliveries)
                .where({ scope: row.scope, k: row.k, token })
                .update({
                    state: 'u',
                    response: null,
                    expires_at: Date.now() + this.#ttlMs,
                }),
        );
        this.#warnIfNotOwned(updated);
    }

    /**
     * Поведение при недоступности БД на первой регистрации.
     * @param adapter Адаптер платформы
     * @param error Ошибка БД
     * @returns Ответ-отказ (`fail-closed`) или `null` — обработать без дедупликации
     */
    #acceptUnavailable(adapter: IPlatformAdapter, error: unknown): IDuplicateDelivery | null {
        if (this.#failurePolicy === 'fail-closed') {
            this.#logError('DbDeliveryDedup: БД недоступна — доставка не принята (fail-closed).', {
                error,
            });
            return { duplicate: true, respond: this.#retryResponse(adapter) };
        }
        this.#logWarn(
            'DbDeliveryDedup: БД недоступна — доставка обрабатывается без дедупликации (fail-open).',
            { error },
        );
        return null;
    }

    /**
     * Поведение при недоступности БД во время ожидания повтора.
     * @param adapter Адаптер платформы
     * @param error Ошибка БД
     * @returns Ответ-отказ (`fail-closed`) или `null` — обработать без дедупликации
     */
    #waitUnavailable(adapter: IPlatformAdapter, error: unknown): IDuplicateDelivery | null {
        if (this.#failurePolicy === 'fail-closed') {
            this.#logError('DbDeliveryDedup: БД недоступна — повтор не принят (fail-closed).', {
                error,
            });
            return { duplicate: true, respond: this.#retryResponse(adapter) };
        }
        this.#logWarn(
            'DbDeliveryDedup: БД недоступна — повтор обрабатывается без дедупликации (fail-open).',
            { error },
        );
        return null;
    }

    /**
     * Ответ-отказ платформы: переопределение адаптера или 500.
     * @param adapter Адаптер платформы
     * @returns Статус и тело ответа
     */
    #retryResponse(adapter: IPlatformAdapter): IDeliveryResponse {
        try {
            const refused = adapter.getRetryResponse?.() ?? null;
            return {
                statusCode: refused?.statusCode ?? 500,
                body: refused?.body ?? 'Internal Server Error',
            };
        } catch {
            return { statusCode: 500, body: 'Internal Server Error' };
        }
    }

    /**
     * Сериализует ранний ack с ограничением размера.
     * @param ack Раннее подтверждение
     * @returns JSON или `null`, если ack не сохраняется
     */
    #serializeAck(ack: IAckEarly): string | null {
        let serialized: string;
        try {
            serialized = JSON.stringify({
                statusCode: ack.statusCode ?? 200,
                body: ack.body ?? 'ok',
                headers: ack.headers,
            });
        } catch (error) {
            this.#logWarn('DbDeliveryDedup: ранний ack не сериализуется.', { error });
            return null;
        }
        const tooLarge =
            this.#ackMaxBytes === 0 || Buffer.byteLength(serialized, 'utf8') > this.#ackMaxBytes;
        if (tooLarge) {
            if (!this.#warnedAckSize) {
                this.#warnedAckSize = true;
                this.#logWarn(
                    this.#ackMaxBytes === 0
                        ? 'DbDeliveryDedup: сохранение раннего ack отключено (ackMaxBytes: 0) — повторы дождутся исхода.'
                        : `DbDeliveryDedup: ранний ack больше ${this.#ackMaxBytes} байт и не сохранён — повторы дождутся исхода.`,
                );
            }
            return null;
        }
        return serialized;
    }

    /**
     * Сериализует ответ платформы с ограничением размера.
     * @param response Ответ, отправленный платформе
     * @returns JSON или `null`, если ответ не сохраняется
     */
    #serializeResponse(response: IDeliveryResponse): string | null {
        let serialized: string;
        try {
            serialized = JSON.stringify({
                statusCode: response.statusCode,
                body: response.body,
                headers: response.headers,
            });
        } catch (error) {
            this.#warnResponse('DbDeliveryDedup: ответ платформы не сериализуется.', error);
            return null;
        }
        if (Buffer.byteLength(serialized, 'utf8') > this.#responseMaxBytes) {
            this.#warnResponse(
                `DbDeliveryDedup: ответ больше ${this.#responseMaxBytes} байт не сохранён — повтор обработает доставку заново.`,
            );
            return null;
        }
        return serialized;
    }

    /**
     * Предупреждает о несохранённом ответе один раз за процесс.
     * @param message Текст предупреждения
     * @param error Причина, если ответ не сериализуется
     */
    #warnResponse(message: string, error?: unknown): void {
        if (this.#warnedResponse) {
            return;
        }
        this.#warnedResponse = true;
        this.#logWarn(message, error === undefined ? undefined : { error });
    }

    /**
     * Создаёт схему и запускает таймер очистки. Ошибка сбрасывает обещание,
     * чтобы следующий запрос мог повторить инициализацию.
     * @returns Промис готовности схемы
     */
    #ensureReady(): Promise<void> {
        if (this.#schemaReady === null) {
            this.#schemaReady = this.#initSchema().catch((error: unknown) => {
                this.#schemaReady = null;
                throw error;
            });
        }
        return this.#schemaReady;
    }

    /** Создаёт таблицы, если разрешено, и включает очистку. */
    async #initSchema(): Promise<void> {
        if (this.#autoCreateTables) {
            await this.#call('создание таблиц координации', () =>
                ensureCoordinationSchema(this.#knex, { tablePrefix: this.#tablePrefix }),
            );
        }
        this.#startCleanup();
    }

    /** Запускает периодическую очистку истёкших доставок. */
    #startCleanup(): void {
        if (this.#cleanupIntervalMs === 0 || this.#cleanupTimer !== null) {
            return;
        }
        const timer = setInterval(() => {
            void this.#cleanup();
        }, this.#cleanupIntervalMs);
        timer.unref();
        this.#cleanupTimer = timer;
    }

    /** Удаляет истёкшие доставки; ошибки не влияют на запросы. */
    async #cleanup(): Promise<void> {
        if (this.#cleanupInFlight) {
            return;
        }
        this.#cleanupInFlight = true;
        try {
            await this.#call('очистка истёкших доставок', () =>
                this.#knex(this.#tables.deliveries)
                    .where({ scope: this.#scope })
                    .andWhere('expires_at', '<=', Date.now())
                    .del(),
            );
            this.#cleanupWarned = false;
        } catch (error) {
            if (!this.#cleanupWarned) {
                this.#cleanupWarned = true;
                this.#logWarn('DbDeliveryDedup: не удалось очистить истёкшие доставки.', {
                    error,
                });
            }
        } finally {
            this.#cleanupInFlight = false;
        }
    }

    /**
     * Увеличивает счётчик ожидающих повторов пары платформа/ключ.
     * @param platform Платформа
     * @param key Ключ доставки
     * @returns Число ожидающих после инкремента
     */
    #addWaiter(platform: string, key: string): number {
        let byKey = this.#waiters.get(platform);
        if (byKey === undefined) {
            byKey = new Map();
            this.#waiters.set(platform, byKey);
        }
        const count = (byKey.get(key) ?? 0) + 1;
        byKey.set(key, count);
        return count;
    }

    /**
     * Уменьшает счётчик ожидающих и убирает пустые записи.
     * @param platform Платформа
     * @param key Ключ доставки
     */
    #removeWaiter(platform: string, key: string): void {
        const byKey = this.#waiters.get(platform);
        if (byKey === undefined) {
            return;
        }
        const count = (byKey.get(key) ?? 0) - 1;
        if (count > 0) {
            byKey.set(key, count);
            return;
        }
        byKey.delete(key);
        if (byKey.size === 0) {
            this.#waiters.delete(platform);
        }
    }

    /**
     * Выполняет запрос к БД с пределом ожидания.
     * @param label Описание операции
     * @param operation Запрос
     * @returns Результат запроса
     */
    async #call<T>(label: string, operation: () => PromiseLike<T>): Promise<T> {
        try {
            const result = operation();
            return await withCommandTimeout(
                this.#applyQueryTimeout(result),
                this.#commandTimeoutMs,
                label,
            );
        } catch (error) {
            throw wrapCoordinationError(label, error);
        }
    }

    /**
     * Включает отмену запроса на сервере, если диалект её поддерживает:
     * тайм-аут вызывающего не освобождает соединение сам по себе.
     * @param value QueryBuilder или промис
     * @returns Тот же объект
     */
    #applyQueryTimeout<T>(value: T): T {
        if (!this.#canCancel) {
            return value;
        }
        const candidate = value as unknown as {
            timeout?: (ms: number, options: { cancel: boolean }) => unknown;
        };
        if (typeof candidate.timeout === 'function') {
            candidate.timeout(this.#commandTimeoutMs, { cancel: true });
        }
        return value;
    }

    /**
     * @param platform Платформа
     * @param key Ключ доставки
     * @returns Ключ строки
     */
    #deliveryKey(platform: string, key: string): IDeliveryKey {
        return {
            scope: this.#scope,
            k: hashCoordinationKey(platform, key),
            platform: boundedLabel(platform),
        };
    }

    /**
     * Предупреждает, что запись уже не принадлежит этому инстансу (TTL или takeover).
     * @param affected Число изменённых строк
     */
    #warnIfNotOwned(affected: number): void {
        if (Number(affected) === 0) {
            this.#logWarn('DbDeliveryDedup: запись доставки уже не принадлежит этому инстансу.');
        }
    }

    /**
     * @param message Текст предупреждения
     * @param meta Метаданные
     */
    #logWarn(message: string, meta?: Record<string, unknown>): void {
        this.#logger?.warn?.(message, meta);
    }

    /**
     * @param message Текст ошибки
     * @param meta Метаданные
     */
    #logError(message: string, meta?: Record<string, unknown>): void {
        this.#logger?.error?.(message, meta);
    }
}

/**
 * Проверяет, что сериализованное значение помещается в колонку TEXT.
 * @param name Имя опции для сообщения
 * @param value Значение опции, байт
 */
function assertTextLimit(name: string, value: number): void {
    if (value > MAX_TEXT_BYTES) {
        throw new TypeError(
            `DB coordination: ${name} не может быть больше ${MAX_TEXT_BYTES} байт (предел TEXT в MySQL/MariaDB).`,
        );
    }
}

/**
 * Проверяет, что передан экземпляр Knex.
 * @param knex Значение опции
 */
function assertKnex(knex: Knex): void {
    const schema = (knex as { schema?: { hasTable?: unknown } }).schema;
    if (typeof knex !== 'function' || typeof schema?.hasTable !== 'function') {
        throw new TypeError('DB coordination: ожидается экземпляр Knex.');
    }
}

/**
 * Отличает дескриптор этой реализации от произвольного `IDeliveryHandle`.
 * @param delivery Дескриптор доставки
 * @returns true, если дескриптор создан этой реализацией
 */
function isOwnDelivery(delivery: IDeliveryHandle | null): delivery is IDbDeliveryHandle {
    return (
        delivery !== null &&
        'token' in delivery &&
        typeof (delivery as IDbDeliveryHandle).token === 'string'
    );
}

/**
 * Хэш тела запроса для ключа дедупликации без проверенной подписи.
 * Повтор приходит с тем же телом, а угадать тело будущего апдейта нельзя.
 * @param body Тело запроса или событие batch-конверта
 * @returns sha256 в hex
 */
function hashBody(body: string | object): string {
    return hashCoordinationBody(typeof body === 'string' ? body : JSON.stringify(body));
}

/**
 * Разбирает сохранённый ранний ack или ответ платформы.
 * @param serialized JSON из БД
 * @returns Ответ платформе или `null`, если запись повреждена
 */
function parseStoredResponse(serialized: string): IDeliveryResponse | null {
    try {
        const parsed = JSON.parse(serialized) as {
            statusCode?: unknown;
            body?: unknown;
            headers?: unknown;
        };
        const statusCode = typeof parsed.statusCode === 'number' ? parsed.statusCode : 200;
        const body = (parsed.body === undefined ? 'ok' : parsed.body) as TRunResult | null;
        const headers =
            parsed.headers !== null &&
            typeof parsed.headers === 'object' &&
            !Array.isArray(parsed.headers)
                ? (parsed.headers as Record<string, string>)
                : undefined;
        return { statusCode, body, ...(headers ? { headers } : {}) };
    } catch {
        return null;
    }
}
