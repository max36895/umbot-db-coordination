import type { Knex } from 'knex';
import knexFactory from 'knex';
import type { IDeliveryHandle, TTurnTask } from 'umbot';
import { DbDeliveryDedup, DbTurnQueue, ensureCoordinationSchema } from '../../src';
import type { IDbDeliveryDedupOptions, IDbTurnQueueOptions } from '../../src';
import { createAdapter, createContext, delay, withTimeout } from '../helpers/sqlite';

/**
 * PostgreSQL-диалект без сервера: `pg-mem` подменяет модуль `pg`, поэтому
 * Knex выполняет настоящий SQL диалекта PostgreSQL. Это не замена живому
 * серверу, но ловит ошибки синтаксиса и типов, которых нет в SQLite.
 */
jest.mock('pg', () => {
    const { DataType, newDb } = jest.requireActual('pg-mem') as typeof import('pg-mem');
    const memory = newDb();
    memory.public.registerFunction({
        name: 'version',
        returns: DataType.text,
        implementation: () => 'PostgreSQL 15.0',
    });
    memory.public.registerFunction({
        name: 'current_schema',
        returns: DataType.text,
        implementation: () => 'public',
    });
    return memory.adapters.createPg();
});

const adapter = createAdapter();

function dedup(db: Knex, overrides: Partial<IDbDeliveryDedupOptions> = {}): DbDeliveryDedup {
    return new DbDeliveryDedup(db, {
        failurePolicy: 'fail-closed',
        pollIntervalMs: 5,
        pollJitterMs: 5,
        cleanupIntervalMs: 0,
        ...overrides,
    });
}

function queue(db: Knex, overrides: Partial<IDbTurnQueueOptions> = {}): DbTurnQueue {
    return new DbTurnQueue(db, {
        failurePolicy: 'fail-closed',
        leaseMs: 500,
        renewMs: 100,
        pollIntervalMs: 5,
        pollJitterMs: 5,
        cleanupIntervalMs: 0,
        ...overrides,
    });
}

function expectHandle(
    value: Awaited<ReturnType<DbDeliveryDedup['accept']>>,
): IDeliveryHandle & { token: string } {
    if (value === null || 'duplicate' in value) {
        throw new Error('доставка не принята');
    }
    return value as IDeliveryHandle & { token: string };
}

interface IGatedTask {
    readonly task: TTurnTask;
    readonly started: Promise<void>;
    release(): void;
    readonly calls: () => number;
}

function gatedTask(label: string, order: string[]): IGatedTask {
    let releaseGate!: () => void;
    const gate = new Promise<void>((resolve) => {
        releaseGate = resolve;
    });
    let startedResolve!: () => void;
    const started = new Promise<void>((resolve) => {
        startedResolve = resolve;
    });
    let calls = 0;
    const task: TTurnTask = async (release) => {
        calls++;
        order.push(label);
        startedResolve();
        try {
            await gate;
        } finally {
            await release();
        }
        return label;
    };
    return { task, started, release: () => releaseGate(), calls: () => calls };
}

describe('PostgreSQL-диалект через pg-mem', () => {
    let db: Knex;

    beforeAll(() => {
        db = knexFactory({
            client: 'pg',
            connection: {},
            pool: { min: 1, max: 1 },
        });
    });

    afterAll(async () => {
        await db.destroy();
    });

    it('создаёт схему в диалекте PostgreSQL', async () => {
        await ensureCoordinationSchema(db);
        expect(await db.schema.hasTable('umbot_coordination_deliveries')).toBe(true);
        expect(await db.schema.hasTable('umbot_coordination_turns')).toBe(true);
    });

    it('повтор получает сохранённый ответ, а невоспроизводимый даёт 503', async () => {
        const first = dedup(db);
        const second = dedup(db, { responseMaxBytes: 16 });
        const key = 'pg-response';
        const delivery = expectHandle(await first.accept(adapter, { id: key }, key));
        const waiting = first.accept(adapter, { id: key }, key);
        await delay(20);
        await first.finish(delivery, true, {
            statusCode: 201,
            body: { ok: true },
            headers: { 'x-pg': '1' },
        });
        expect(await withTimeout(waiting, 2000, 'response')).toEqual({
            duplicate: true,
            respond: { statusCode: 201, body: { ok: true }, headers: { 'x-pg': '1' } },
        });

        const otherKey = 'pg-unreplayable';
        const other = expectHandle(await second.accept(adapter, { id: otherKey }, otherKey));
        const otherWaiting = second.accept(adapter, { id: otherKey }, otherKey);
        await delay(20);
        await second.finish(other, true, { statusCode: 200, body: 'x'.repeat(100) });
        expect(await withTimeout(otherWaiting, 2000, 'unreplayable')).toEqual({
            duplicate: true,
            respond: { statusCode: 503, body: 'Service Unavailable' },
        });
        expectHandle(await second.accept(adapter, { id: otherKey }, otherKey));
    });

    it('drop даёт busy, latest вытесняет ожидающего на другом провайдере', async () => {
        const firstInstance = queue(db);
        const olderInstance = queue(db);
        const newerInstance = queue(db);
        const order: string[] = [];
        const first = gatedTask('first', order);
        const older = gatedTask('older', order);
        const newer = gatedTask('newer', order);

        const firstRun = firstInstance.run(createContext('latest', 'pg-latest'), first.task);
        await withTimeout(first.started, 2000, 'first');
        const olderRun = olderInstance.run(createContext('latest', 'pg-latest'), older.task);
        await delay(30);
        const newerRun = newerInstance.run(createContext('latest', 'pg-latest'), newer.task);
        expect(await withTimeout(olderRun, 2000, 'older')).toBe('busy');
        expect(older.calls()).toBe(0);
        first.release();
        await withTimeout(firstRun, 2000, 'first run');
        await withTimeout(newer.started, 2000, 'newer');
        newer.release();
        await withTimeout(newerRun, 2000, 'newer run');
        expect(order).toEqual(['first', 'newer']);

        const drop = gatedTask('drop', order);
        const dropRun = firstInstance.run(createContext('drop', 'pg-drop'), drop.task);
        await withTimeout(drop.started, 2000, 'drop');
        expect(
            await firstInstance.run(createContext('drop', 'pg-drop'), async (release) => {
                await release();
                return 'second';
            }),
        ).toBe('busy');
        drop.release();
        await withTimeout(dropRun, 2000, 'drop run');
    });
});
