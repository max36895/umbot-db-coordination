import type { Knex } from 'knex';
import { CoordinationUnavailableError } from './errors';

/**
 * Умеет ли диалект отменять запрос на сервере. Knex выставляет флаг
 * `canCancelQuery` для PostgreSQL и MySQL/MariaDB; SQLite отмену не
 * поддерживает и полагается на тайм-аут вызывающего.
 * @param knex Экземпляр Knex
 * @returns true, если можно применять `timeout(..., { cancel: true })`
 */
export function canCancelQueries(knex: Knex): boolean {
    return Boolean(
        (knex as unknown as { client?: { canCancelQuery?: boolean } }).client?.canCancelQuery,
    );
}

/**
 * Уникальное нарушение ограничения БД: запись уже создана другим инстансом.
 * Коды драйверов: PostgreSQL, MySQL/MariaDB, SQLite, MSSQL.
 * @param error Ошибка драйвера
 * @returns true, если запись нарушает уникальный ключ/первичный ключ
 */
export function isUniqueViolation(error: unknown): boolean {
    if (error === null || typeof error !== 'object') {
        return false;
    }
    const code = (error as { code?: unknown }).code;
    if (
        code === '23505' ||
        code === 'ER_DUP_ENTRY' ||
        code === 'SQLITE_CONSTRAINT' ||
        code === 'SQLITE_CONSTRAINT_PRIMARYKEY' ||
        code === 'SQLITE_CONSTRAINT_UNIQUE'
    ) {
        return true;
    }
    const errno = (error as { errno?: unknown }).errno;
    const number = (error as { number?: unknown }).number;
    return errno === 1062 || number === 2601 || number === 2627 || errno === 2601 || errno === 2627;
}

/**
 * Оборачивает ошибку БД в {@link CoordinationUnavailableError}, сохраняя
 * исходную причину. Уже обёрнутая ошибка возвращается как есть.
 * @param label Описание операции
 * @param error Ошибка драйвера
 * @returns Ошибка координации
 */
export function wrapCoordinationError(label: string, error: unknown): CoordinationUnavailableError {
    if (error instanceof CoordinationUnavailableError) {
        return error;
    }
    return new CoordinationUnavailableError(`DB: ${label}.`, { cause: error });
}

/**
 * Ограничивает ожидание запроса к БД. Зависший запрос не должен
 * превращать ответ платформе в тайм-аут; запрос при этом может завершиться
 * позже, поэтому вызывающий код перепроверяет владение записью.
 * @param promise Запрос Knex
 * @param ms Предел ожидания, мс
 * @param label Описание операции для сообщения об ошибке
 * @returns Результат запроса
 */
export function withCommandTimeout<T>(
    promise: PromiseLike<T>,
    ms: number,
    label: string,
): Promise<T> {
    return new Promise<T>((resolve, reject) => {
        const timer = setTimeout(() => {
            reject(
                new CoordinationUnavailableError(`DB не ответила за ${ms} мс: ${label}.`, {
                    timeout: true,
                }),
            );
        }, ms);
        timer.unref();
        promise.then(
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

/**
 * Пауза между попытками захвата. Таймер с `unref()`: ожидание не должно
 * удерживать процесс, его держит принятый HTTP-запрос.
 * @param ms Длительность паузы
 * @returns Промис паузы
 */
export function sleep(ms: number): Promise<void> {
    return new Promise<void>((resolve) => {
        const timer = setTimeout(resolve, ms);
        timer.unref();
    });
}

/**
 * Пауза, которая завершается досрочно при отключении клиента платформы.
 * @param ms Длительность паузы
 * @param signal Сигнал отключения клиента
 * @returns Промис паузы
 */
export function sleepUnlessAborted(ms: number, signal: AbortSignal | undefined): Promise<void> {
    if (signal === undefined) {
        return sleep(ms);
    }
    return new Promise<void>((resolve) => {
        let timer: NodeJS.Timeout | null = null;
        let finished = false;
        const finish = (): void => {
            if (finished) {
                return;
            }
            finished = true;
            if (timer !== null) {
                clearTimeout(timer);
            }
            signal.removeEventListener('abort', finish);
            resolve();
        };
        signal.addEventListener('abort', finish, { once: true });
        // Сигнал мог быть уже отменён между проверкой и подпиской.
        if (signal.aborted) {
            finish();
            return;
        }
        timer = setTimeout(finish, ms);
        timer.unref();
    });
}

/**
 * Пауза опроса с разбросом (jitter): ожидающие не бьют в БД залпом.
 * @param base Базовая пауза, мс
 * @param jitter Добавка, мс
 * @returns Пауза `[base, base + jitter)`, мс
 */
export function pollDelay(base: number, jitter: number): number {
    if (jitter <= 0) {
        return base;
    }
    return base + Math.floor(Math.random() * jitter);
}
