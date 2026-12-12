/**
 * Политика поведения при недоступности БД. Значение задаётся явно:
 * молчаливого выбора «по умолчанию» нет — от него зависит, потеряется
 * событие платформы или пользователь получит повторную обработку.
 */
export type TCoordinationFailurePolicy = 'fail-open' | 'fail-closed';

/**
 * Минимальный логгер провайдера. Дедупликация не получает `AppContext`
 * в контракте `IDeliveryDedup`, поэтому логгер передаётся опцией.
 */
export interface ICoordinationLogger {
    /** Предупреждение: деградация, потеря блокировки, пропуск ack. */
    warn?: (message: string, meta?: Record<string, unknown>) => void;
    /** Ошибка: запрос к БД не выполнился. */
    error?: (message: string, meta?: Record<string, unknown>) => void;
}

/**
 * Общие опции обоих провайдеров.
 */
export interface IDbCoordinationOptions {
    /**
     * Поведение при недоступности БД.
     * - `'fail-open'` — продолжить обработку без координации: событие может
     *   обработаться дважды, взаимное исключение не гарантируется.
     * - `'fail-closed'` — отказать в приёме: дедупликация отдаёт ответ-отказ
     *   платформе, очередь бросает ошибку (ядро ответит 500).
     */
    failurePolicy: TCoordinationFailurePolicy;
    /**
     * Область ключей: позволяет делить одну базу между ботами и окружениями.
     * Строка до 64 символов.
     * @default 'umbot'
     */
    scope?: string;
    /**
     * Префикс имён таблиц. Из него собираются `<prefix>_deliveries` и
     * `<prefix>_turns`. Латинские буквы, цифры и `_`, до 24 символов.
     * @default 'umbot_coordination'
     */
    tablePrefix?: string;
    /**
     * Предел ожидания одного запроса к БД, мс. Зависший запрос не должен
     * превращать ответ платформе в тайм-аут.
     * @default 2000
     */
    commandTimeoutMs?: number;
    /**
     * Создавать недостающие таблицы при первом обращении. Выключите, если
     * схему ведут миграции, а у пользователя БД нет прав на DDL.
     * @default true
     */
    autoCreateTables?: boolean;
    /**
     * Период очистки истёкших записей, мс. `0` — не запускать таймер:
     * очистку выполняет внешняя задача (cron, миграция).
     * @default 60000
     */
    cleanupIntervalMs?: number;
    /**
     * Закрывать переданный экземпляр Knex в `destroy()`. По умолчанию клиент
     * принадлежит вызывающему: обычно он общий с адаптером БД.
     * @default false
     */
    closeClient?: boolean;
    /** Логгер провайдера; без него предупреждения не выводятся. */
    logger?: ICoordinationLogger;
}

const MAX_SCOPE_LENGTH = 64;
const MAX_TABLE_PREFIX_LENGTH = 24;
const TABLE_PREFIX_PATTERN = /^[A-Za-z_][A-Za-z0-9_]*$/;

/**
 * Проверяет обязательные и общие опции. Вызывается конструкторами,
 * чтобы ошибка конфигурации была видна при создании провайдера, а не на
 * первом вебхуке.
 * @param options Опции провайдера
 */
export function validateBaseOptions(options: IDbCoordinationOptions): void {
    if (options === null || typeof options !== 'object') {
        throw new TypeError('DB coordination: опции обязательны.');
    }
    if (options.failurePolicy !== 'fail-open' && options.failurePolicy !== 'fail-closed') {
        throw new TypeError(
            "DB coordination: failurePolicy обязателен: 'fail-open' или 'fail-closed'.",
        );
    }
    if (options.scope !== undefined) {
        if (typeof options.scope !== 'string' || options.scope.trim() === '') {
            throw new TypeError('DB coordination: scope должен быть непустой строкой.');
        }
        if (options.scope.length > MAX_SCOPE_LENGTH) {
            throw new TypeError(
                `DB coordination: scope не должен быть длиннее ${MAX_SCOPE_LENGTH} символов.`,
            );
        }
    }
    if (options.tablePrefix !== undefined) {
        validateTablePrefix(options.tablePrefix);
    }
    if (options.commandTimeoutMs !== undefined) {
        assertPositiveInteger('commandTimeoutMs', options.commandTimeoutMs);
    }
    if (options.closeClient !== undefined && typeof options.closeClient !== 'boolean') {
        throw new TypeError('DB coordination: closeClient должен быть boolean.');
    }
    if (options.autoCreateTables !== undefined && typeof options.autoCreateTables !== 'boolean') {
        throw new TypeError('DB coordination: autoCreateTables должен быть boolean.');
    }
    if (options.cleanupIntervalMs !== undefined) {
        assertPositiveInteger('cleanupIntervalMs', options.cleanupIntervalMs, 0);
    }
}

/**
 * Проверяет префикс таблиц: он подставляется в идентификаторы SQL, поэтому
 * допускаются только буквы, цифры и `_`.
 * @param prefix Префикс таблиц
 */
export function validateTablePrefix(prefix: string): void {
    if (typeof prefix !== 'string' || prefix === '') {
        throw new TypeError('DB coordination: tablePrefix должен быть непустой строкой.');
    }
    if (prefix.length > MAX_TABLE_PREFIX_LENGTH) {
        throw new TypeError(
            `DB coordination: tablePrefix не должен быть длиннее ${MAX_TABLE_PREFIX_LENGTH} символов.`,
        );
    }
    if (!TABLE_PREFIX_PATTERN.test(prefix)) {
        throw new TypeError(
            'DB coordination: tablePrefix может содержать только латинские буквы, цифры и "_" и не начинаться с цифры.',
        );
    }
}

/**
 * Проверяет целое значение опции.
 * @param name Имя опции для сообщения
 * @param value Значение опции
 * @param min Минимально допустимое значение
 */
export function assertPositiveInteger(name: string, value: number, min = 1): void {
    if (!Number.isInteger(value) || value < min) {
        throw new TypeError(`DB coordination: ${name} должна быть целым числом не меньше ${min}.`);
    }
}

/**
 * Область ключей со значением по умолчанию.
 * @param scope Значение опции
 * @returns Область ключей
 */
export function resolveScope(scope: string | undefined): string {
    return scope ?? 'umbot';
}

/**
 * Префикс таблиц со значением по умолчанию.
 * @param prefix Значение опции
 * @returns Префикс таблиц
 */
export function resolveTablePrefix(prefix: string | undefined): string {
    return prefix ?? 'umbot_coordination';
}
