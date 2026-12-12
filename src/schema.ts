import type { Knex } from 'knex';
import { resolveTablePrefix, validateTablePrefix } from './options';

/**
 * Имена таблиц координации.
 */
export interface ICoordinationTables {
    /** Завершённые и обрабатываемые доставки вебхуков */
    deliveries: string;
    /** Блокировки разговоров и счётчики свежести `latest` */
    turns: string;
}

/**
 * Имена таблиц для префикса.
 * @param tablePrefix Префикс таблиц
 * @returns Имена таблиц доставок и разговоров
 */
export function coordinationTableNames(tablePrefix?: string): ICoordinationTables {
    const prefix = resolveTablePrefix(tablePrefix);
    validateTablePrefix(prefix);
    return {
        deliveries: `${prefix}_deliveries`,
        turns: `${prefix}_turns`,
    };
}

/**
 * Создаёт недостающие таблицы координации. Безопасно вызывать из миграций
 * и из нескольких инстансов одновременно: гонка `hasTable`/`createTable`
 * разрешается повторной проверкой.
 *
 * @param knex Экземпляр Knex
 * @param options Префикс таблиц
 * @returns Имена созданных (или уже существующих) таблиц
 *
 * @example
 * ```ts
 * import knex from 'knex';
 * import { ensureCoordinationSchema } from 'umbot-db-coordination';
 *
 * const db = knex({ client: 'pg', connection: process.env.DATABASE_URL });
 * await ensureCoordinationSchema(db);
 * ```
 */
export async function ensureCoordinationSchema(
    knex: Knex,
    options: { tablePrefix?: string } = {},
): Promise<ICoordinationTables> {
    const tables = coordinationTableNames(options.tablePrefix);
    const prefix = resolveTablePrefix(options.tablePrefix);
    await ensureTable(knex, tables.deliveries, async () => {
        await knex.schema.createTable(tables.deliveries, (table) => {
            table.string('scope', 64).notNullable();
            table.string('k', 64).notNullable();
            table.string('platform', 128).notNullable();
            table.string('token', 128).notNullable();
            table.string('state', 1).notNullable();
            table.text('ack');
            table.text('response');
            table.bigInteger('expires_at').notNullable();
            table.primary(['scope', 'k']);
            table.index(['scope', 'expires_at'], `${prefix}_deliveries_exp_idx`);
        });
    });
    await ensureTable(knex, tables.turns, async () => {
        await knex.schema.createTable(tables.turns, (table) => {
            table.string('scope', 64).notNullable();
            table.string('k', 64).notNullable();
            table.string('platform', 128).notNullable();
            table.string('token', 128);
            table.bigInteger('lock_expires_at').notNullable().defaultTo(0);
            table.bigInteger('seq').notNullable().defaultTo(0);
            table.bigInteger('seq_expires_at').notNullable().defaultTo(0);
            table.primary(['scope', 'k']);
            table.index(['scope', 'lock_expires_at'], `${prefix}_turns_lock_idx`);
            table.index(['scope', 'seq_expires_at'], `${prefix}_turns_seq_idx`);
        });
    });
    return tables;
}

/**
 * Создаёт таблицу, если её нет. Второй инстанс может успеть между
 * `hasTable` и `createTable`: ошибку «уже существует» считаем успехом.
 * @param knex Экземпляр Knex
 * @param name Имя таблицы
 * @param create Создание таблицы
 */
async function ensureTable(knex: Knex, name: string, create: () => Promise<void>): Promise<void> {
    if (await knex.schema.hasTable(name)) {
        return;
    }
    try {
        await create();
    } catch (error) {
        try {
            if (await knex.schema.hasTable(name)) {
                return;
            }
        } catch {
            // Проверка тоже упала: важнее исходная ошибка создания таблицы.
        }
        throw error;
    }
}
