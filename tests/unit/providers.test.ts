import type { Knex } from 'knex';
import type { IDeliveryHandle, TRunResult } from 'umbot';
import { CoordinationUnavailableError, DbDeliveryDedup, DbTurnQueue } from '../../src';
import { createAdapter, createAppContext, createContext, createSqlite } from '../helpers/sqlite';

/** БД, которая падает на любом запросе: проверка политики отказа. */
function brokenKnex(): Knex {
    const broken = (() => {
        throw new Error('db is down');
    }) as unknown as Knex;
    (broken as unknown as { schema: { hasTable: () => Promise<boolean> } }).schema = {
        hasTable: async (): Promise<boolean> => {
            throw new Error('db is down');
        },
    };
    return broken;
}

/** Заглушка Knex с наблюдаемым destroy(): запросов не выполняет. */
function destroyableKnex(destroy: () => Promise<void>): Knex {
    const fake = (() => {
        throw new Error('query is not expected');
    }) as unknown as Knex;
    (fake as unknown as { schema: { hasTable: () => Promise<boolean> } }).schema = {
        hasTable: async (): Promise<boolean> => true,
    };
    (fake as unknown as { destroy: () => Promise<void> }).destroy = destroy;
    return fake;
}

const adapter = createAdapter();

describe('DbDeliveryDedup: краевые случаи', () => {
    let db: Knex;

    beforeAll(() => {
        db = createSqlite();
    });

    afterAll(async () => {
        await db.destroy();
    });

    it('несериализуемый ack и ответ не роняют провайдера', async () => {
        const logger = { warn: jest.fn() };
        const dedup = new DbDeliveryDedup(db, {
            failurePolicy: 'fail-open',
            cleanupIntervalMs: 0,
            pollIntervalMs: 5,
            pollJitterMs: 5,
            logger,
        });
        const delivery = await dedup.accept(adapter, { id: 'circular' }, 'circular');
        if (delivery === null || 'duplicate' in delivery) {
            throw new Error('доставка не принята');
        }
        const circular: Record<string, unknown> = {};
        circular.self = circular;
        await dedup.setDeliveryAck(delivery, { when: 'now', body: circular });
        await dedup.finish(delivery, true, { statusCode: 200, body: circular });
        expect(logger.warn).toHaveBeenCalledTimes(2);
    });

    it('без ID доставки и с ошибкой адаптера запросы к БД не идут', async () => {
        const dedup = new DbDeliveryDedup(brokenKnex(), {
            failurePolicy: 'fail-closed',
            autoCreateTables: false,
            cleanupIntervalMs: 0,
        });
        const withoutId = { platformName: 'unit', isSignatureCheckEnabled: (): boolean => true };
        const emptyId = { ...withoutId, getDeliveryId: (): string => '' };
        const brokenId = {
            ...withoutId,
            getDeliveryId: (): string => {
                throw new Error('adapter');
            },
        };
        const brokenSignature = {
            ...withoutId,
            getDeliveryId: (): string => 'x',
            isSignatureCheckEnabled: (): boolean => {
                throw new Error('signature');
            },
        };
        await expect(dedup.accept(withoutId as never, {}, '')).resolves.toBeNull();
        await expect(dedup.accept(emptyId as never, {}, '')).resolves.toBeNull();
        await expect(dedup.accept(brokenId as never, {}, '')).resolves.toBeNull();
        await expect(dedup.acceptEvent(brokenSignature as never, { id: 'x' })).resolves.toBeNull();
    });

    it('finish потерянной записи только предупреждает', async () => {
        const logger = { warn: jest.fn() };
        const dedup = new DbDeliveryDedup(db, {
            failurePolicy: 'fail-open',
            cleanupIntervalMs: 0,
            logger,
        });
        const delivery = await dedup.accept(adapter, { id: 'lost' }, 'lost');
        if (delivery === null || 'duplicate' in delivery) {
            throw new Error('доставка не принята');
        }
        const foreign: IDeliveryHandle & { token: string } = {
            platform: delivery.platform,
            key: delivery.key,
            token: 'foreign',
        };
        await dedup.finish(foreign, true);
        expect(logger.warn).toHaveBeenCalledTimes(1);
        await dedup.finish(delivery, true);
        expect(logger.warn).toHaveBeenCalledTimes(1);
    });

    it('ready() повторяет инициализацию после ошибки и отдаёт её политике', async () => {
        const dedup = new DbDeliveryDedup(brokenKnex(), {
            failurePolicy: 'fail-open',
            cleanupIntervalMs: 0,
        });
        await expect(dedup.ready()).rejects.toThrow('создание таблиц координации');
        await expect(dedup.ready()).rejects.toThrow('создание таблиц координации');
    });

    it('destroy закрывает клиент при closeClient', async () => {
        const destroy = jest.fn(async (): Promise<void> => undefined);
        const local = destroyableKnex(destroy);
        const dedup = new DbDeliveryDedup(local, {
            failurePolicy: 'fail-open',
            closeClient: true,
            cleanupIntervalMs: 0,
        });
        await dedup.destroy();
        expect(destroy).toHaveBeenCalledTimes(1);
    });
});

describe('DbTurnQueue: краевые случаи', () => {
    it('serial fail-open выполняет задачу без БД', async () => {
        const instance = new DbTurnQueue(brokenKnex(), {
            failurePolicy: 'fail-open',
            autoCreateTables: false,
            cleanupIntervalMs: 0,
        });
        const result = await instance.run(
            createContext('serial', 'serial-open', {}, createAppContext()),
            async (release): Promise<TRunResult> => {
                await release();
                return 'done';
            },
        );
        expect(result).toBe('done');
    });

    it('latest fail-closed отказывает при недоступной БД', async () => {
        const instance = new DbTurnQueue(brokenKnex(), {
            failurePolicy: 'fail-closed',
            autoCreateTables: false,
            cleanupIntervalMs: 0,
        });
        await expect(
            instance.run(
                createContext('latest', 'latest-closed'),
                async (): Promise<TRunResult> => 'no',
            ),
        ).rejects.toBeInstanceOf(CoordinationUnavailableError);
    });

    it('wait fail-open выполняет задачу без блокировки', async () => {
        const instance = new DbTurnQueue(brokenKnex(), {
            failurePolicy: 'fail-open',
            autoCreateTables: false,
            cleanupIntervalMs: 0,
        });
        const result = await instance.run(
            createContext('wait', 'wait-open'),
            async (release): Promise<TRunResult> => {
                await release();
                return 'done';
            },
        );
        expect(result).toBe('done');
    });

    it('destroy закрывает клиент при closeClient', async () => {
        const destroy = jest.fn(async (): Promise<void> => undefined);
        const local = destroyableKnex(destroy);
        const instance = new DbTurnQueue(local, {
            failurePolicy: 'fail-open',
            closeClient: true,
            cleanupIntervalMs: 0,
        });
        await instance.destroy();
        expect(destroy).toHaveBeenCalledTimes(1);
    });
});
