import { randomUUID } from 'node:crypto';
import type { Knex } from 'knex';
import {
    EMetric,
    type ITurnQueue,
    type ITurnQueueContext,
    type TRunResult,
    type TTurnConcurrencyMode,
    type TTurnTask,
} from 'umbot';
import {
    canCancelQueries,
    isUniqueViolation,
    pollDelay,
    sleep,
    withCommandTimeout,
    wrapCoordinationError,
} from './db';
import { CoordinationUnavailableError } from './errors';
import { boundedLabel, hashCoordinationKey } from './keys';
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
 * Опции очереди разговоров.
 */
export interface IDbTurnQueueOptions extends IDbCoordinationOptions {
    /**
     * Время жизни блокировки разговора, мс. Пока handler работает, блокировка
     * продлевается; после падения процесса она истекает за это время.
     * @default 30000
     */
    leaseMs?: number;
    /**
     * Период продления блокировки, мс. Не больше половины `leaseMs`;
     * держите `renewMs + commandTimeoutMs < leaseMs`, иначе зависшее
     * продление отпустит блокировку раньше времени.
     * @default leaseMs / 3
     */
    renewMs?: number;
    /**
     * Базовая пауза опроса свободной блокировки, мс.
     * @default 50
     */
    pollIntervalMs?: number;
    /**
     * Разброс паузы опроса, мс: фактическая пауза `[pollIntervalMs, pollIntervalMs + pollJitterMs)`.
     * @default 50
     */
    pollJitterMs?: number;
    /**
     * Время жизни счётчика свежести `latest`, мс. Продлевается на каждый
     * запрос; не даёт счётчикам копиться для неактивных разговоров.
     * @default 3600000
     */
    latestSeqTtlMs?: number;
    /**
     * Идентификатор инстанса в fencing-токене. По умолчанию случайный UUID.
     * При явном значении должен быть уникальным среди реплик: одинаковый
     * идентификатор делает токены двух процессов неотличимыми. Не длиннее
     * 100 символов — токен хранится в `varchar(128)`.
     */
    instanceId?: string;
}

const DEFAULT_LEASE_MS = 30_000;
const DEFAULT_POLL_INTERVAL_MS = 50;
const DEFAULT_POLL_JITTER_MS = 50;
const DEFAULT_LATEST_SEQ_TTL_MS = 60 * 60 * 1000;

/** Ожидающий запрос локальной serial-очереди. */
interface ISerialWaiter {
    readonly context: ITurnQueueContext;
    readonly task: TTurnTask;
    readonly resolve: (result: TRunResult) => void;
    readonly reject: (error: unknown) => void;
}

/** Состояние локальной serial-очереди одного разговора. */
interface ISerialState {
    readonly queue: ISerialWaiter[];
}

/** Управление продлением блокировки: `lost` не даёт логировать потерю дважды. */
interface ILockGuard {
    lost: boolean;
    stop(): void;
}

/** Ключ строки разговора. */
interface ITurnKey {
    readonly scope: string;
    readonly k: string;
    readonly platform: string;
}

/** Строка таблицы разговоров. */
interface ITurnRow {
    readonly scope: string;
    readonly k: string;
    readonly platform: string;
    readonly token: string | null;
    readonly lock_expires_at: number | string;
    readonly seq: number | string;
    readonly seq_expires_at: number | string;
}

/**
 * Очередь запросов разговоров в реляционной БД.
 *
 * Реализует {@link ITurnQueue} для нескольких инстансов: блокировка на
 * разговор — условный `UPDATE` строки с fencing-токеном; продление на
 * длинных handler'ах удерживает её, после падения процесса она истекает
 * по TTL.
 *
 * Режимы:
 * - `drop` — блокировка занята, сразу `busyResponse`;
 * - `wait` — ждать до `maxWait`, затем выполнить без блокировки (как в ядре);
 * - `serial` — локальная FIFO-очередь + взаимное исключение; между
 *   инстансами строгий порядок не гарантируется;
 * - `latest` — счётчик свежести в БД: ожидающий отменяется, если его обошёл
 *   более новый запрос (в том числе с другого инстанса).
 *
 * @example
 * ```ts
 * import knex from 'knex';
 * import { DbTurnQueue } from 'umbot-db-coordination';
 *
 * const db = knex({ client: 'pg', connection: process.env.DATABASE_URL });
 * const bot = new Bot();
 * bot.setCoordination({
 *     turnQueue: new DbTurnQueue(db, { failurePolicy: 'fail-closed' }),
 * });
 * ```
 */
export class DbTurnQueue implements ITurnQueue {
    readonly #knex: Knex;
    readonly #scope: string;
    readonly #tablePrefix: string;
    readonly #tables: ICoordinationTables;
    readonly #failurePolicy: TCoordinationFailurePolicy;
    readonly #commandTimeoutMs: number;
    readonly #leaseMs: number;
    readonly #renewMs: number;
    readonly #pollIntervalMs: number;
    readonly #pollJitterMs: number;
    readonly #latestSeqTtlMs: number;
    readonly #instanceId: string;
    readonly #closeClient: boolean;
    readonly #autoCreateTables: boolean;
    readonly #cleanupIntervalMs: number;
    readonly #canCancel: boolean;
    readonly #logger: ICoordinationLogger | undefined;

    /** Локальные serial-очереди: ключ строки → ожидающие. */
    readonly #serial = new Map<string, ISerialState>();
    /** Ожидающие `latest` этого процесса: ключ строки → отмена. */
    readonly #latestLocal = new Map<string, () => void>();
    /** Принятые запросы для `drain()`. */
    readonly #pending = new Set<Promise<TRunResult>>();
    /** Остановки продления активных блокировок для `destroy()`. */
    readonly #renewStops = new Set<() => void>();
    /** Обещание создания схемы: общее для параллельных запросов. */
    #schemaReady: Promise<void> | null = null;
    /** Таймер очистки истёкших строк. */
    #cleanupTimer: NodeJS.Timeout | null = null;
    /** Очистка уже идёт: новый тик не должен копить запросы. */
    #cleanupInFlight = false;
    #cleanupWarned = false;
    #turnCounter = 0;
    #destroyed = false;

    /**
     * @param knex Экземпляр Knex (общий с дедупликацией, адаптером БД или отдельный)
     * @param options Опции; `failurePolicy` обязательна
     */
    constructor(knex: Knex, options: IDbTurnQueueOptions) {
        validateBaseOptions(options);
        assertKnex(knex);
        this.#knex = knex;
        this.#scope = resolveScope(options.scope);
        this.#tablePrefix = resolveTablePrefix(options.tablePrefix);
        this.#tables = coordinationTableNames(this.#tablePrefix);
        this.#failurePolicy = options.failurePolicy;
        this.#commandTimeoutMs = options.commandTimeoutMs ?? 2000;
        this.#leaseMs = options.leaseMs ?? DEFAULT_LEASE_MS;
        this.#pollIntervalMs = options.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS;
        this.#pollJitterMs = options.pollJitterMs ?? DEFAULT_POLL_JITTER_MS;
        this.#latestSeqTtlMs = options.latestSeqTtlMs ?? DEFAULT_LATEST_SEQ_TTL_MS;
        this.#closeClient = options.closeClient ?? false;
        this.#autoCreateTables = options.autoCreateTables ?? true;
        this.#cleanupIntervalMs = options.cleanupIntervalMs ?? 60_000;
        this.#canCancel = canCancelQueries(knex);
        this.#logger = options.logger;
        assertPositiveInteger('leaseMs', this.#leaseMs, 3);
        this.#renewMs = options.renewMs ?? Math.max(1, Math.floor(this.#leaseMs / 3));
        assertPositiveInteger('renewMs', this.#renewMs);
        if (this.#renewMs >= this.#leaseMs) {
            throw new TypeError('DB coordination: renewMs должен быть меньше leaseMs.');
        }
        if (this.#renewMs * 2 > this.#leaseMs) {
            throw new TypeError(
                'DB coordination: renewMs должен быть не больше половины leaseMs, иначе зависшее продление отпустит блокировку.',
            );
        }
        assertPositiveInteger('pollIntervalMs', this.#pollIntervalMs);
        assertPositiveInteger('pollJitterMs', this.#pollJitterMs, 0);
        assertPositiveInteger('latestSeqTtlMs', this.#latestSeqTtlMs);
        if (options.instanceId !== undefined && options.instanceId.trim() === '') {
            throw new TypeError('DB coordination: instanceId должен быть непустой строкой.');
        }
        if (options.instanceId !== undefined && options.instanceId.length > 100) {
            throw new TypeError(
                'DB coordination: instanceId не должен быть длиннее 100 символов (token varchar(128)).',
            );
        }
        this.#instanceId = options.instanceId ?? randomUUID();
    }

    /**
     * Создаёт недостающие таблицы и запускает очистку истёкших строк.
     * Вызывать явно не обязательно: провайдер делает это при первом запросе.
     * @returns Промис готовности схемы
     */
    async ready(): Promise<void> {
        await this.#ensureReady();
    }

    /**
     * Выполняет задачу с учётом режима конкурентности.
     * @param context Параметры очереди для запроса
     * @param task Задача выполнения запроса
     * @returns Результат выполнения запроса
     */
    run(context: ITurnQueueContext, task: TTurnTask): Promise<TRunResult> {
        if (this.#destroyed) {
            return Promise.reject(
                new CoordinationUnavailableError('DbTurnQueue: run() после destroy().'),
            );
        }
        if (context.sessionKey === '') {
            return task(() => undefined);
        }
        const promise = this.#dispatch(context, task);
        this.#pending.add(promise);
        const cleanup = (): void => {
            this.#pending.delete(promise);
        };
        void promise.then(cleanup, cleanup);
        return promise;
    }

    /** Дожидается завершения принятых запросов. */
    async drain(): Promise<void> {
        while (this.#pending.size > 0) {
            await Promise.allSettled([...this.#pending]);
        }
    }

    /**
     * Останавливает продление блокировок, очистку и освобождает соединение,
     * если клиент создан этим провайдером (`closeClient: true`).
     */
    async destroy(): Promise<void> {
        this.#destroyed = true;
        for (const stop of [...this.#renewStops]) {
            stop();
        }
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
            this.#logger?.warn?.('DbTurnQueue: соединение с БД закрыто принудительно.', { error });
        }
    }

    /**
     * @param context Параметры очереди
     * @param task Задача
     * @returns Промис выполнения
     */
    #dispatch(context: ITurnQueueContext, task: TTurnTask): Promise<TRunResult> {
        if (context.mode === 'drop') {
            return this.#runDrop(context, task);
        }
        if (context.mode === 'serial') {
            return this.#runSerial(context, task);
        }
        if (context.mode === 'latest') {
            return this.#runLatest(context, task);
        }
        return this.#runWait(context, task);
    }

    /**
     * `drop`: одна попытка захвата, занято — сразу `busyResponse`.
     * @param context Параметры очереди
     * @param task Задача
     * @returns Результат
     */
    async #runDrop(context: ITurnQueueContext, task: TTurnTask): Promise<TRunResult> {
        const key = this.#turnKey(context);
        const token = this.#newToken();
        let acquired: boolean;
        try {
            await this.#ensureReady();
            acquired = await this.#acquire(key, token);
        } catch (error) {
            return await this.#onFailure(context, task, error, 'drop');
        }
        if (!acquired) {
            return await this.#busy(context, 'drop');
        }
        return await this.#execute(context, task, key, token);
    }

    /**
     * `wait`: ждать освобождения до `maxWait`, затем выполнить без блокировки.
     * @param context Параметры очереди
     * @param task Задача
     * @returns Результат
     */
    async #runWait(context: ITurnQueueContext, task: TTurnTask): Promise<TRunResult> {
        const key = this.#turnKey(context);
        const token = this.#newToken();
        const start = Date.now();
        let acquired: boolean;
        try {
            await this.#ensureReady();
            acquired = await this.#acquire(key, token);
        } catch (error) {
            return await this.#onFailure(context, task, error, 'wait');
        }
        if (acquired) {
            return await this.#execute(context, task, key, token);
        }
        if (context.maxWait > 0) {
            for (;;) {
                const remaining = context.maxWait - (Date.now() - start);
                if (remaining <= 0) {
                    break;
                }
                await sleep(Math.min(this.#delay(), remaining));
                try {
                    acquired = await this.#acquire(key, token);
                } catch (error) {
                    return await this.#onFailure(context, task, error, 'wait');
                }
                if (acquired) {
                    this.#logWait(context, Date.now() - start);
                    return await this.#execute(context, task, key, token);
                }
            }
        }
        this.#logWait(context, Date.now() - start);
        return await this.#execute(context, task, null, null);
    }

    /**
     * `serial`: локальная FIFO-очередь, затем взаимное исключение через БД.
     * @param context Параметры очереди
     * @param task Задача
     * @returns Результат
     */
    #runSerial(context: ITurnQueueContext, task: TTurnTask): Promise<TRunResult> {
        const key = this.#turnKey(context);
        const existing = this.#serial.get(key.k);
        if (existing === undefined) {
            const state: ISerialState = { queue: [] };
            this.#serial.set(key.k, state);
            return this.#startSerial(state, key, context, task);
        }
        if (existing.queue.length >= context.maxQueue) {
            return this.#busy(context, 'serial');
        }
        return new Promise<TRunResult>((resolve, reject) => {
            existing.queue.push({ context, task, resolve, reject });
        });
    }

    /**
     * Запускает голову локальной serial-очереди: ждёт блокировку, выполняет
     * задачу и передаёт ход следующему ожидающему.
     * @param state Состояние локальной очереди
     * @param key Ключ строки
     * @param context Параметры очереди
     * @param task Задача
     * @returns Результат
     */
    async #startSerial(
        state: ISerialState,
        key: ITurnKey,
        context: ITurnQueueContext,
        task: TTurnTask,
    ): Promise<TRunResult> {
        try {
            const token = this.#newToken();
            try {
                await this.#ensureReady();
                await this.#acquireWithPolling(key, token);
            } catch (error) {
                if (this.#failurePolicy === 'fail-closed') {
                    throw error;
                }
                this.#logFailOpen(context, 'serial', error);
                return await this.#execute(context, task, null, null);
            }
            return await this.#execute(context, task, key, token);
        } finally {
            this.#advanceSerial(state, key);
        }
    }

    /**
     * `latest`: счётчик свежести в БД и отмена локальных ожидающих.
     * @param context Параметры очереди
     * @param task Задача
     * @returns Результат
     */
    #runLatest(context: ITurnQueueContext, task: TTurnTask): Promise<TRunResult> {
        const key = this.#turnKey(context);
        const token = this.#newToken();
        return new Promise<TRunResult>((resolve, reject) => {
            let settled = false;
            let cancelled = false;
            let cancel: () => void = () => undefined;
            const deactivate = (): void => {
                // Снимаем только свою запись: более новый запрос мог её заменить.
                if (this.#latestLocal.get(key.k) === cancel) {
                    this.#latestLocal.delete(key.k);
                }
            };
            const settle = (result: TRunResult): void => {
                if (settled) {
                    return;
                }
                settled = true;
                deactivate();
                resolve(result);
            };
            const fail = (error: unknown): void => {
                if (settled) {
                    return;
                }
                settled = true;
                deactivate();
                reject(error);
            };
            cancel = (): void => {
                if (settled) {
                    return;
                }
                cancelled = true;
                // Вытесненный ожидающий отвечает платформе пустым подтверждением.
                let value: TRunResult;
                try {
                    value = this.#busyValue(context, 'latest');
                } catch (error) {
                    fail(error);
                    return;
                }
                settle(value);
            };
            const previous = this.#latestLocal.get(key.k);
            this.#latestLocal.set(key.k, cancel);
            if (previous !== undefined) {
                // Предыдущего ожидающего снимаем сразу, не дожидаясь опроса счётчика.
                previous();
            }
            void this.#latestLoop(
                context,
                task,
                key,
                token,
                cancel,
                deactivate,
                () => cancelled,
            ).then((result) => {
                if (result !== 'cancelled') {
                    settle(result);
                }
            }, fail);
        });
    }

    /**
     * Ждёт блокировку в режиме `latest`, проверяя, не обошёл ли нас более
     * свежий запрос. Захваченная и уже неактуальная блокировка отпускается.
     * @param context Параметры очереди
     * @param task Задача
     * @param key Ключ строки
     * @param token Fencing-токен
     * @param cancel Отмена ожидания с ответом `busyResponse`
     * @param deactivate Снять запись из карты локальных ожидающих
     * @param isCancelled Ожидание уже отменено
     * @returns Результат или `'cancelled'`
     */
    async #latestLoop(
        context: ITurnQueueContext,
        task: TTurnTask,
        key: ITurnKey,
        token: string,
        cancel: () => void,
        deactivate: () => void,
        isCancelled: () => boolean,
    ): Promise<TRunResult | 'cancelled'> {
        let seq: number;
        try {
            await this.#ensureReady();
            seq = await this.#nextSeq(key);
        } catch (error) {
            return await this.#latestUnavailable(context, task, deactivate, error, isCancelled);
        }
        for (;;) {
            if (isCancelled()) {
                return 'cancelled';
            }
            let current: number | null;
            try {
                current = await this.#readSeq(key);
            } catch (error) {
                return await this.#latestUnavailable(context, task, deactivate, error, isCancelled);
            }
            if (current !== null && current > seq) {
                cancel();
                return 'cancelled';
            }
            let acquired: boolean;
            try {
                acquired = await this.#acquire(key, token);
            } catch (error) {
                return await this.#latestUnavailable(context, task, deactivate, error, isCancelled);
            }
            if (isCancelled()) {
                if (acquired) {
                    await this.#releaseQuietly(context, key, token);
                }
                return 'cancelled';
            }
            if (!acquired) {
                await sleep(this.#delay());
                continue;
            }
            let latest: number | null;
            try {
                latest = await this.#readSeq(key);
            } catch (error) {
                // Блокировка уже наша: терять её из-за проверки нельзя.
                this.#logWarn(
                    context,
                    'DbTurnQueue: не удалось проверить свежесть latest — turn выполняется с блокировкой.',
                    { error },
                );
                latest = null;
            }
            if (isCancelled()) {
                await this.#releaseQuietly(context, key, token);
                return 'cancelled';
            }
            if (latest !== null && latest > seq) {
                await this.#releaseQuietly(context, key, token);
                cancel();
                return 'cancelled';
            }
            deactivate();
            return await this.#execute(context, task, key, token);
        }
    }

    /**
     * Поведение latest при недоступности БД: `fail-open` выполняет задачу
     * без блокировки, `fail-closed` пробрасывает ошибку.
     * @param context Параметры очереди
     * @param task Задача
     * @param deactivate Снять запись из карты локальных ожидающих
     * @param error Ошибка БД
     * @param isCancelled Ожидание уже отменено
     * @returns Результат или `'cancelled'`
     */
    async #latestUnavailable(
        context: ITurnQueueContext,
        task: TTurnTask,
        deactivate: () => void,
        error: unknown,
        isCancelled: () => boolean,
    ): Promise<TRunResult | 'cancelled'> {
        if (this.#failurePolicy === 'fail-closed') {
            throw error;
        }
        if (isCancelled()) {
            return 'cancelled';
        }
        deactivate();
        this.#logFailOpen(context, 'latest', error);
        return await this.#execute(context, task, null, null);
    }

    /**
     * Ждёт блокировку без предела: её TTL ограничивает жизнь упавшего
     * владельца. Используется только локальной serial-очередью.
     * @param key Ключ строки
     * @param token Fencing-токен
     */
    async #acquireWithPolling(key: ITurnKey, token: string): Promise<void> {
        for (;;) {
            if (await this.#acquire(key, token)) {
                return;
            }
            await sleep(this.#delay());
        }
    }

    /**
     * Выполняет задачу и освобождает блокировку в `finally`. `release` можно
     * вызывать повторно: ядро уже вызывает её само.
     * @param context Параметры очереди
     * @param task Задача
     * @param key Ключ строки или `null` — выполнение без блокировки
     * @param token Fencing-токен или `null`
     * @returns Результат задачи
     */
    async #execute(
        context: ITurnQueueContext,
        task: TTurnTask,
        key: ITurnKey | null,
        token: string | null,
    ): Promise<TRunResult> {
        const guard =
            key !== null && token !== null ? this.#startRenewal(context, key, token) : null;
        let released = false;
        const release = async (): Promise<void> => {
            if (released) {
                return;
            }
            released = true;
            guard?.stop();
            if (key === null || token === null) {
                return;
            }
            try {
                const updated = await this.#call('освобождение блокировки', () =>
                    this.#knex(this.#tables.turns)
                        .where({ scope: key.scope, k: key.k, token })
                        .update({ token: null, lock_expires_at: 0 }),
                );
                if (Number(updated) === 0 && !guard?.lost) {
                    this.#logWarn(
                        context,
                        'DbTurnQueue: блокировка разговора уже не принадлежала этому turn при освобождении.',
                        { platform: context.platform },
                    );
                }
            } catch (error) {
                this.#logWarn(
                    context,
                    'DbTurnQueue: не удалось освободить блокировку разговора — она истечёт по TTL.',
                    { platform: context.platform, error },
                );
            }
        };
        try {
            return await task(release);
        } finally {
            await release();
        }
    }

    /**
     * Запускает периодическое продление блокировки. Потеря блокировки не
     * прерывает handler — ядро сознательно не отменяет выполнение; turn
     * продолжает работу, взаимное исключение для него больше не гарантируется.
     * @param context Параметры очереди
     * @param key Ключ строки
     * @param token Fencing-токен
     * @returns Управление продлением
     */
    #startRenewal(context: ITurnQueueContext, key: ITurnKey, token: string): ILockGuard {
        const guard: ILockGuard = { lost: false, stop: () => undefined };
        let timer: NodeJS.Timeout | null = null;
        let stopped = false;
        let warnedError = false;
        const stop = (): void => {
            stopped = true;
            if (timer !== null) {
                clearTimeout(timer);
                timer = null;
            }
            this.#renewStops.delete(stop);
        };
        guard.stop = stop;
        const schedule = (): void => {
            if (stopped) {
                return;
            }
            timer = setTimeout(() => {
                timer = null;
                if (stopped) {
                    return;
                }
                void this.#renew(key, token).then(
                    (updated) => {
                        if (stopped) {
                            return;
                        }
                        if (Number(updated) === 0) {
                            guard.lost = true;
                            this.#logWarn(
                                context,
                                'DbTurnQueue: блокировка разговора потеряна во время обработки — turn продолжает работу, взаимное исключение для него больше не гарантируется.',
                                { platform: context.platform },
                            );
                            stop();
                            return;
                        }
                        warnedError = false;
                        schedule();
                    },
                    (error: unknown) => {
                        if (stopped) {
                            return;
                        }
                        if (!warnedError) {
                            warnedError = true;
                            this.#logWarn(
                                context,
                                'DbTurnQueue: не удалось продлить блокировку разговора — повтор через renewMs.',
                                { platform: context.platform, error },
                            );
                        }
                        schedule();
                    },
                );
            }, this.#renewMs);
            timer.unref();
        };
        schedule();
        this.#renewStops.add(stop);
        return guard;
    }

    /**
     * Продлевает блокировку, если она всё ещё принадлежит токену.
     * @param key Ключ строки
     * @param token Fencing-токен
     * @returns Число изменённых строк
     */
    async #renew(key: ITurnKey, token: string): Promise<number> {
        const updated = await this.#call('продление блокировки', () =>
            this.#knex(this.#tables.turns)
                .where({ scope: key.scope, k: key.k, token })
                .update({ lock_expires_at: Date.now() + this.#leaseMs }),
        );
        return Number(updated);
    }

    /**
     * Передаёт ход следующему ожидающему локальной serial-очереди. Ошибка
     * предыдущей задачи очередь не ломает.
     * @param state Состояние локальной очереди
     * @param key Ключ строки
     */
    #advanceSerial(state: ISerialState, key: ITurnKey): void {
        const next = state.queue.shift();
        if (next !== undefined) {
            void this.#startSerial(state, key, next.context, next.task).then(
                next.resolve,
                next.reject,
            );
            return;
        }
        this.#serial.delete(key.k);
    }

    /**
     * Занимает блокировку разговора. После тайм-аута запрос мог выполниться:
     * проверяем владение по токену перед отказом.
     * @param key Ключ строки
     * @param token Fencing-токен
     * @returns true — блокировка захвачена
     */
    async #acquire(key: ITurnKey, token: string): Promise<boolean> {
        const now = Date.now();
        try {
            if (await this.#updateLock(key, token, now)) {
                return true;
            }
            return await this.#insertLock(key, token, now);
        } catch (error) {
            if (error instanceof CoordinationUnavailableError && error.timeout) {
                try {
                    const owner = await this.#readOwner(key);
                    if (owner === token) {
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
     * Занимает строку, если её блокировка свободна или истекла.
     * @param key Ключ строки
     * @param token Fencing-токен
     * @param now Текущее время, мс
     * @returns true — блокировка захвачена
     */
    async #updateLock(key: ITurnKey, token: string, now: number): Promise<boolean> {
        const updated = await this.#call('захват блокировки разговора', () =>
            this.#knex(this.#tables.turns)
                .where({ scope: key.scope, k: key.k })
                .andWhere('lock_expires_at', '<=', now)
                .update({ token, lock_expires_at: now + this.#leaseMs }),
        );
        return Number(updated) > 0;
    }

    /**
     * Создаёт строку разговора с захваченной блокировкой. Если строку уже
     * создал другой инстанс — ещё одна попытка занять истёкшую блокировку.
     * @param key Ключ строки
     * @param token Fencing-токен
     * @param now Текущее время, мс
     * @returns true — блокировка захвачена
     */
    async #insertLock(key: ITurnKey, token: string, now: number): Promise<boolean> {
        try {
            const insert = this.#knex(this.#tables.turns).insert({
                scope: key.scope,
                k: key.k,
                platform: key.platform,
                token,
                lock_expires_at: now + this.#leaseMs,
                seq: 0,
                seq_expires_at: 0,
            });
            await withCommandTimeout(
                this.#applyQueryTimeout(insert),
                this.#commandTimeoutMs,
                'захват блокировки разговора',
            );
            return true;
        } catch (error) {
            if (!isUniqueViolation(error)) {
                throw wrapCoordinationError('захват блокировки разговора', error);
            }
            return await this.#updateLock(key, token, now);
        }
    }

    /**
     * Освобождает блокировку без сообщения об ошибке: используется, когда
     * захваченная блокировка уже неактуальна.
     * @param context Параметры очереди
     * @param key Ключ строки
     * @param token Fencing-токен
     */
    async #releaseQuietly(context: ITurnQueueContext, key: ITurnKey, token: string): Promise<void> {
        try {
            await this.#call('освобождение блокировки', () =>
                this.#knex(this.#tables.turns)
                    .where({ scope: key.scope, k: key.k, token })
                    .update({ token: null, lock_expires_at: 0 }),
            );
        } catch (error) {
            this.#logWarn(context, 'DbTurnQueue: не удалось освободить блокировку разговора.', {
                error,
            });
        }
    }

    /**
     * @param key Ключ строки
     * @returns Владелец блокировки или `null`
     */
    async #readOwner(key: ITurnKey): Promise<string | null> {
        const selected = await this.#call('проверка блокировки разговора', () =>
            this.#knex<ITurnRow>(this.#tables.turns)
                .select('token')
                .where({ scope: key.scope, k: key.k })
                .first(),
        );
        return selected?.token ?? null;
    }

    /**
     * Увеличивает счётчик свежести `latest` и продлевает его TTL. Строка
     * обновляется в транзакции: `UPDATE` блокирует её до `SELECT`, поэтому
     * инстансы получают разные значения.
     * @param key Ключ строки
     * @returns Новое значение счётчика
     */
    async #nextSeq(key: ITurnKey): Promise<number> {
        const expiresAt = Date.now() + this.#latestSeqTtlMs;
        const increment = (): Promise<number | null> =>
            this.#call('счётчик свежести latest', () =>
                this.#knex.transaction(async (trx) => {
                    const updated = await this.#applyQueryTimeout(
                        trx(this.#tables.turns)
                            .where({ scope: key.scope, k: key.k })
                            .update({
                                seq: trx.raw('?? + 1', ['seq']),
                                seq_expires_at: expiresAt,
                            }),
                    );
                    if (Number(updated) === 0) {
                        return null;
                    }
                    const selected = await this.#applyQueryTimeout(
                        trx<ITurnRow>(this.#tables.turns)
                            .select('seq')
                            .where({ scope: key.scope, k: key.k })
                            .first(),
                    );
                    return Number(selected?.seq ?? 0);
                }),
            );
        let seq = await increment();
        if (seq === null) {
            // Строки ещё нет: создаём и повторяем, а не вставляем её на каждом запросе.
            await this.#ensureTurnRow(key);
            seq = await increment();
        }
        return seq ?? 0;
    }

    /**
     * @param key Ключ строки
     * @returns Текущее значение счётчика или `null`
     */
    async #readSeq(key: ITurnKey): Promise<number | null> {
        const selected = await this.#call('чтение счётчика свежести latest', () =>
            this.#knex<ITurnRow>(this.#tables.turns)
                .select('seq')
                .where({ scope: key.scope, k: key.k })
                .first(),
        );
        if (selected === undefined) {
            return null;
        }
        const parsed = Number(selected.seq);
        return Number.isFinite(parsed) ? parsed : null;
    }

    /**
     * Создаёт строку разговора, если её ещё нет.
     * @param key Ключ строки
     */
    async #ensureTurnRow(key: ITurnKey): Promise<void> {
        try {
            const insert = this.#knex(this.#tables.turns).insert({
                scope: key.scope,
                k: key.k,
                platform: key.platform,
                token: null,
                lock_expires_at: 0,
                seq: 0,
                // Не 0: иначе очистка может удалить строку между ensure и транзакцией latest.
                seq_expires_at: Date.now() + this.#latestSeqTtlMs,
            });
            await withCommandTimeout(
                this.#applyQueryTimeout(insert),
                this.#commandTimeoutMs,
                'создание записи разговора',
            );
        } catch (error) {
            if (!isUniqueViolation(error)) {
                throw wrapCoordinationError('создание записи разговора', error);
            }
        }
    }

    /**
     * Поведение при недоступности БД: `fail-open` выполняет задачу без
     * блокировки, `fail-closed` пробрасывает ошибку в ядро.
     * @param context Параметры очереди
     * @param task Задача
     * @param error Ошибка БД
     * @param mode Режим для лога
     * @returns Результат
     */
    async #onFailure(
        context: ITurnQueueContext,
        task: TTurnTask,
        error: unknown,
        mode: TTurnConcurrencyMode,
    ): Promise<TRunResult> {
        if (this.#failurePolicy === 'fail-closed') {
            throw error;
        }
        this.#logFailOpen(context, mode, error);
        return await this.#execute(context, task, null, null);
    }

    /**
     * @param context Параметры очереди
     * @param mode Режим очереди
     * @param error Ошибка БД
     */
    #logFailOpen(context: ITurnQueueContext, mode: TTurnConcurrencyMode, error: unknown): void {
        context.appContext.logWarn(
            `DbTurnQueue: БД недоступна — запрос выполняется без распределённой блокировки (fail-open, turnConcurrency: ${mode}).`,
            { platform: context.platform, mode, error },
        );
    }

    /**
     * Запрос не обработан: разговор занят. Ответ платформе читается лениво —
     * только здесь.
     * @param context Параметры очереди
     * @param reason Режим, по которому запрос не обработан
     * @returns Промис `busyResponse`
     */
    #busy(context: ITurnQueueContext, reason: 'drop' | 'serial' | 'latest'): Promise<TRunResult> {
        try {
            return Promise.resolve(this.#busyValue(context, reason));
        } catch (error) {
            // Getter busyResponse мог бросить: контракт всё равно возвращает промис.
            return Promise.reject(error);
        }
    }

    /**
     * @param context Параметры очереди
     * @param reason Режим, по которому запрос не обработан
     * @returns Тело подтверждения платформы
     */
    #busyValue(context: ITurnQueueContext, reason: 'drop' | 'serial' | 'latest'): TRunResult {
        context.appContext.logWarn(
            `DbTurnQueue: запрос разговора не обработан — разговор занят (turnConcurrency: ${reason}). Ответ платформе — пустое подтверждение.`,
            { platform: context.platform, sessionKey: sanitizeLogValue(context.sessionKey) },
        );
        if (context.appContext.usedMetric) {
            context.appContext.logMetric(EMetric.QUEUE_DROPPED, 1, {
                platform: context.platform,
                reason,
            });
        }
        return context.busyResponse;
    }

    /**
     * @param context Параметры очереди
     * @param waitedMs Сколько запрос ждал блокировку
     */
    #logWait(context: ITurnQueueContext, waitedMs: number): void {
        if (context.appContext.usedMetric) {
            context.appContext.logMetric(EMetric.QUEUE_WAIT, waitedMs, {
                platform: context.platform,
            });
        }
    }

    /**
     * @param context Параметры очереди
     * @returns Ключ строки
     */
    #turnKey(context: ITurnQueueContext): ITurnKey {
        return {
            scope: this.#scope,
            k: hashCoordinationKey(context.platform, context.sessionKey),
            platform: boundedLabel(context.platform),
        };
    }

    /**
     * @returns Пауза опроса с jitter
     */
    #delay(): number {
        return pollDelay(this.#pollIntervalMs, this.#pollJitterMs);
    }

    /**
     * @returns Уникальный fencing-токен запроса
     */
    #newToken(): string {
        this.#turnCounter++;
        return `${this.#instanceId}:${this.#turnCounter}`;
    }

    /**
     * @param context Параметры очереди
     * @param message Текст предупреждения
     * @param meta Метаданные
     */
    #logWarn(context: ITurnQueueContext, message: string, meta?: Record<string, unknown>): void {
        context.appContext.logWarn(message, meta);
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

    /** Запускает периодическую очистку истёкших строк разговоров. */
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

    /** Удаляет строки, у которых истекли блокировка и счётчик `latest`. */
    async #cleanup(): Promise<void> {
        if (this.#cleanupInFlight) {
            return;
        }
        this.#cleanupInFlight = true;
        try {
            const now = Date.now();
            await this.#call('очистка истёкших разговоров', () =>
                this.#knex(this.#tables.turns)
                    .where({ scope: this.#scope })
                    .andWhere('lock_expires_at', '<=', now)
                    .andWhere('seq_expires_at', '<=', now)
                    .del(),
            );
            this.#cleanupWarned = false;
        } catch (error) {
            if (!this.#cleanupWarned) {
                this.#cleanupWarned = true;
                this.#logger?.warn?.('DbTurnQueue: не удалось очистить истёкшие разговоры.', {
                    error,
                });
            }
        } finally {
            this.#cleanupInFlight = false;
        }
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
 * Убирает управляющие символы из значения перед записью в мету лога:
 * `sessionKey` с Алисы/SmartApp контролируется payload.
 * @param value Значение сессии
 * @returns Безопасная строка до 64 символов
 */
function sanitizeLogValue(value: string): string {
    let result = '';
    for (const char of value) {
        const code = char.charCodeAt(0);
        result += code < 0x20 || code === 0x7f ? ' ' : char;
        if (result.length >= 64) {
            break;
        }
    }
    return result;
}
