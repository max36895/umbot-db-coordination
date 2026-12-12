/**
 * Реализации координации umbot в реляционной БД (Knex): дедупликация
 * доставок и очередь разговоров для нескольких инстансов.
 *
 * Контракты `IDeliveryDedup`/`ITurnQueue` и in-memory реализации живут в ядре
 * umbot; пакет их не заменяет и не требует правок ядра.
 *
 * @example
 * ```ts
 * import { Bot } from 'umbot';
 * import knex from 'knex';
 * import { DbDeliveryDedup, DbTurnQueue } from 'umbot-db-coordination';
 *
 * const db = knex({ client: 'pg', connection: process.env.DATABASE_URL });
 * const bot = new Bot();
 * bot.setCoordination({
 *     deliveryDedup: new DbDeliveryDedup(db, { failurePolicy: 'fail-closed' }),
 *     turnQueue: new DbTurnQueue(db, { failurePolicy: 'fail-closed' }),
 * });
 * ```
 */
export { DbDeliveryDedup } from './DbDeliveryDedup';
export type { IDbDeliveryDedupOptions } from './DbDeliveryDedup';
export { DbTurnQueue } from './DbTurnQueue';
export type { IDbTurnQueueOptions } from './DbTurnQueue';
export { CoordinationUnavailableError } from './errors';
export type {
    ICoordinationLogger,
    IDbCoordinationOptions,
    TCoordinationFailurePolicy,
} from './options';
export {
    coordinationTableNames,
    ensureCoordinationSchema,
    type ICoordinationTables,
} from './schema';
