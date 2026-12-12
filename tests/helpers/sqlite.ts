import knexFactory, { type Knex } from 'knex';
import type { AppContext, IPlatformAdapter, ITurnQueueContext, TTurnConcurrencyMode } from 'umbot';

/**
 * SQLite в памяти для тестов. Пул из одного соединения: у `:memory:` каждая
 * новая сессия — отдельная база.
 * @returns Экземпляр Knex
 */
export function createSqlite(): Knex {
    return knexFactory({
        client: 'better-sqlite3',
        connection: { filename: ':memory:' },
        useNullAsDefault: true,
        pool: { min: 1, max: 1 },
    });
}

/**
 * @param overrides Переопределения логгера и метрик
 * @returns Заглушка контекста приложения
 */
export function createAppContext(overrides: Partial<AppContext> = {}): AppContext {
    return {
        usedMetric: false,
        logWarn: (): void => undefined,
        logError: (): void => undefined,
        logMetric: (): void => undefined,
        platforms: {},
        ...overrides,
    } as unknown as AppContext;
}

/**
 * @param mode Режим очереди
 * @param sessionKey Ключ разговора
 * @param overrides Переопределения ожидания/глубины
 * @param appContext Контекст приложения
 * @returns Контекст очереди
 */
export function createContext(
    mode: TTurnConcurrencyMode,
    sessionKey: string,
    overrides: Partial<ITurnQueueContext> = {},
    appContext: AppContext = createAppContext(),
): ITurnQueueContext {
    return {
        platform: 'sqlite-test',
        sessionKey,
        mode,
        maxWait: 2000,
        maxQueue: 32,
        busyResponse: 'busy',
        appContext,
        ...overrides,
    };
}

/** Минимальный адаптер: ключ доставки — `query.id`, подпись «проверена». */
export function createAdapter(signature = true): IPlatformAdapter {
    return {
        platformName: 'sqlite-test',
        getDeliveryId: (query: unknown): string => String((query as { id: string }).id),
        isSignatureCheckEnabled: (): boolean => signature,
        getRetryResponse: (): { statusCode: number; body: string } => ({
            statusCode: 429,
            body: 'retry',
        }),
    } as unknown as IPlatformAdapter;
}

/**
 * @param ms Пауза
 * @returns Промис паузы
 */
export function delay(ms: number): Promise<void> {
    return new Promise<void>((resolve) => {
        const timer = setTimeout(resolve, ms);
        timer.unref();
    });
}

/**
 * @param promise Промис
 * @param ms Предел ожидания
 * @param label Описание для ошибки
 * @returns Значение промиса
 */
export function withTimeout<T>(promise: PromiseLike<T>, ms: number, label: string): Promise<T> {
    return new Promise<T>((resolve, reject) => {
        const timer = setTimeout(() => {
            reject(new Error(`${label}: превышен предел ${ms} мс.`));
        }, ms);
        timer.unref();
        Promise.resolve(promise).then(
            (value) => {
                clearTimeout(timer);
                resolve(value);
            },
            (error: unknown) => {
                clearTimeout(timer);
                reject(error);
            },
        );
    });
}
