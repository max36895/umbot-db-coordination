import { randomUUID } from 'node:crypto';
import type { Knex } from 'knex';
import { EMetric, type TTurnTask } from 'umbot';
import {
    CoordinationUnavailableError,
    DbDeliveryDedup,
    DbTurnQueue,
    ensureCoordinationSchema,
    type IDbDeliveryDedupOptions,
    type IDbTurnQueueOptions,
} from '../../src';
import {
    createAdapter,
    createAppContext,
    createContext,
    createSqlite,
    delay,
    withTimeout,
} from '../helpers/sqlite';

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

function uniqueKey(): string {
    return randomUUID();
}

function expectHandle(value: Awaited<ReturnType<DbDeliveryDedup['accept']>>): {
    platform: string;
    key: string;
    token: string;
} {
    if (value === null || 'duplicate' in value) {
        throw new Error('доставка не принята');
    }
    return value as { platform: string; key: string; token: string };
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

describe('DbDeliveryDedup на SQLite', () => {
    let db: Knex;

    beforeAll(() => {
        db = createSqlite();
    });

    afterAll(async () => {
        await db.destroy();
    });

    it('создаёт таблицы при первом запросе и повтор ждёт исхода', async () => {
        const key = uniqueKey();
        const instance = dedup(db);
        const delivery = expectHandle(await instance.accept(adapter, { id: key }, key));
        expect(await db.schema.hasTable('umbot_coordination_deliveries')).toBe(true);
        let settled = false;
        const duplicate = instance.accept(adapter, { id: key }, key).then((value) => {
            settled = true;
            return value;
        });
        await delay(30);
        expect(settled).toBe(false);
        await instance.finish(delivery, true);
        expect(await withTimeout(duplicate, 2000, 'duplicate')).toEqual({
            duplicate: true,
            respond: { statusCode: 200, body: 'ok' },
        });
    });

    it('повтор получает сохранённый ответ платформы', async () => {
        const key = uniqueKey();
        const first = dedup(db);
        const second = dedup(db);
        const delivery = expectHandle(await first.accept(adapter, { id: key }, key));
        const waiting = second.accept(adapter, { id: key }, key);
        await delay(20);
        const response = {
            statusCode: 201,
            body: { ok: true, key },
            headers: { 'x-response': 'yes' },
        };
        await first.finish(delivery, true, response);
        expect(await withTimeout(waiting, 2000, 'response')).toEqual({
            duplicate: true,
            respond: response,
        });
        expect(await second.accept(adapter, { id: key }, key)).toEqual({
            duplicate: true,
            respond: response,
        });
    });

    it('ранний ack виден ожидающему и позднему повтору', async () => {
        const key = uniqueKey();
        const first = dedup(db);
        const second = dedup(db);
        const delivery = expectHandle(await first.accept(adapter, { id: key }, key));
        const waiting = second.accept(adapter, { id: key }, key);
        await delay(20);
        await first.setDeliveryAck(delivery, {
            when: 'now',
            statusCode: 202,
            body: 'accepted',
            headers: { 'x-ack': '1' },
        });
        const expected = {
            duplicate: true,
            respond: { statusCode: 202, body: 'accepted', headers: { 'x-ack': '1' } },
        };
        expect(await withTimeout(waiting, 2000, 'ack')).toEqual(expected);
        expect(await second.accept(adapter, { id: key }, key)).toEqual(expected);
        await first.finish(delivery, true);
    });

    it('после сбоя повтор забирает обработку', async () => {
        const key = uniqueKey();
        const first = dedup(db);
        const second = dedup(db);
        const delivery = expectHandle(await first.accept(adapter, { id: key }, key));
        const waiting = second.accept(adapter, { id: key }, key);
        await delay(20);
        await first.finish(delivery, false);
        const taken = expectHandle(await withTimeout(waiting, 2000, 'takeover'));
        await second.finish(taken, true);
    });

    it('отключение клиента освобождает ожидание без ответа', async () => {
        const key = uniqueKey();
        const first = dedup(db);
        const delivery = expectHandle(await first.accept(adapter, { id: key }, key));
        const controller = new AbortController();
        const waiting = first.accept(adapter, { id: key }, key, controller.signal);
        await delay(20);
        controller.abort();
        expect(await withTimeout(waiting, 2000, 'abort')).toEqual({
            duplicate: true,
            respond: null,
        });
        await first.finish(delivery, true);
    });

    it('события без подписи различаются по содержимому', async () => {
        const instance = dedup(db);
        const plain = createAdapter(false);
        const event = { id: uniqueKey(), text: 'same' };
        const other = { id: uniqueKey(), text: 'same' };
        const one = expectHandle(await instance.acceptEvent(plain, event));
        const two = expectHandle(await instance.acceptEvent(plain, other));
        await instance.finish(one, true);
        await instance.finish(two, true);
        expect(await instance.acceptEvent(plain, event)).toEqual({
            duplicate: true,
            respond: { statusCode: 200, body: 'ok' },
        });
    });

    it('не больше 16 ожидающих повторов одной доставки', async () => {
        const key = uniqueKey();
        const instance = dedup(db);
        const delivery = expectHandle(await instance.accept(adapter, { id: key }, key));
        const waiters = Array.from({ length: 16 }, () =>
            instance.accept(adapter, { id: key }, key),
        );
        await delay(150);
        expect(
            await withTimeout(instance.accept(adapter, { id: key }, key), 2000, 'overflow'),
        ).toEqual({
            duplicate: true,
            respond: { statusCode: 503, body: 'Service Unavailable' },
        });
        await instance.finish(delivery, true);
        const results = await withTimeout(Promise.all(waiters), 2000, 'waiters');
        for (const result of results) {
            expect(result).toEqual({
                duplicate: true,
                respond: { statusCode: 200, body: 'ok' },
            });
        }
    });

    it('ожидающий повтор забирает доставку после истечения processingTtl', async () => {
        const key = uniqueKey();
        const first = dedup(db, { processingTtlMs: 100 });
        const second = dedup(db);
        expectHandle(await first.accept(adapter, { id: key }, key));
        const waiting = second.accept(adapter, { id: key }, key);
        await delay(40);
        const taken = expectHandle(await withTimeout(waiting, 3000, 'processing lease takeover'));
        await second.finish(taken, true);
    });

    it('истёкшая обработка освобождает доставку другому инстансу', async () => {
        const key = uniqueKey();
        const first = dedup(db, { processingTtlMs: 50 });
        const second = dedup(db);
        expectHandle(await first.accept(adapter, { id: key }, key));
        await delay(120);
        const taken = expectHandle(
            await withTimeout(second.accept(adapter, { id: key }, key), 2000, 'processing ttl'),
        );
        await second.finish(taken, true);
    });

    it('несохранённый ответ: ожидающий получает 503, следующий accept обрабатывает заново', async () => {
        const key = uniqueKey();
        const first = dedup(db, { responseMaxBytes: 16 });
        const second = dedup(db);
        const delivery = expectHandle(await first.accept(adapter, { id: key }, key));
        const waiting = second.accept(adapter, { id: key }, key);
        await delay(20);
        await first.finish(delivery, true, { statusCode: 200, body: 'x'.repeat(100) });
        expect(await withTimeout(waiting, 2000, 'unreplayable')).toEqual({
            duplicate: true,
            respond: { statusCode: 503, body: 'Service Unavailable' },
        });
        const taken = expectHandle(
            await withTimeout(second.accept(adapter, { id: key }, key), 2000, 'next accept'),
        );
        await second.finish(taken, true);
    });

    it('слишком большой ack не сохраняется: повтор ждёт исхода', async () => {
        const key = uniqueKey();
        const instance = dedup(db, { ackMaxBytes: 8 });
        const delivery = expectHandle(await instance.accept(adapter, { id: key }, key));
        await instance.setDeliveryAck(delivery, { when: 'now', body: 'x'.repeat(100) });
        let settled = false;
        const waiting = instance.accept(adapter, { id: key }, key).then((value) => {
            settled = true;
            return value;
        });
        await delay(30);
        expect(settled).toBe(false);
        await instance.finish(delivery, true);
        expect(await withTimeout(waiting, 2000, 'ack size')).toEqual({
            duplicate: true,
            respond: { statusCode: 200, body: 'ok' },
        });
    });

    it('fail-open и fail-closed при недоступной БД', async () => {
        const open = dedup(brokenKnex(), { autoCreateTables: false, failurePolicy: 'fail-open' });
        await expect(open.accept(adapter, { id: 'x' }, 'x')).resolves.toBeNull();
        const closed = dedup(brokenKnex(), {
            autoCreateTables: false,
            failurePolicy: 'fail-closed',
        });
        await expect(closed.accept(adapter, { id: 'y' }, 'y')).resolves.toEqual({
            duplicate: true,
            respond: { statusCode: 429, body: 'retry' },
        });
    });

    it('autoCreateTables: false не создаёт таблицы: запрос уходит в политику отказа', async () => {
        const empty = createSqlite();
        const instance = dedup(empty, { autoCreateTables: false });
        await expect(instance.ready()).resolves.toBeUndefined();
        await expect(instance.accept(adapter, { id: 'x' }, 'x')).resolves.toEqual({
            duplicate: true,
            respond: { statusCode: 429, body: 'retry' },
        });
        expect(await empty.schema.hasTable('umbot_coordination_deliveries')).toBe(false);
        await empty.destroy();
    });

    it('ensureCoordinationSchema идемпотентна и поддерживает свой префикс', async () => {
        const local = createSqlite();
        await ensureCoordinationSchema(local, { tablePrefix: 'bot_coord' });
        await ensureCoordinationSchema(local, { tablePrefix: 'bot_coord' });
        expect(await local.schema.hasTable('bot_coord_deliveries')).toBe(true);
        expect(await local.schema.hasTable('bot_coord_turns')).toBe(true);
        await local.destroy();
    });
});

describe('DbTurnQueue на SQLite', () => {
    let db: Knex;

    beforeAll(() => {
        db = createSqlite();
    });

    afterAll(async () => {
        await db.destroy();
    });

    it('drop: занятой разговор сразу получает busyResponse', async () => {
        const key = uniqueKey();
        const instance = queue(db);
        const order: string[] = [];
        const first = gatedTask('first', order);
        const second = gatedTask('second', order);
        const firstRun = instance.run(createContext('drop', key), first.task);
        await withTimeout(first.started, 2000, 'first');
        expect(await instance.run(createContext('drop', key), second.task)).toBe('busy');
        expect(second.calls()).toBe(0);
        first.release();
        await withTimeout(firstRun, 2000, 'first run');
    });

    it('wait: второй turn стартует после освобождения', async () => {
        const key = uniqueKey();
        const instance = queue(db);
        const order: string[] = [];
        const first = gatedTask('first', order);
        const second = gatedTask('second', order);
        const firstRun = instance.run(createContext('wait', key), first.task);
        await withTimeout(first.started, 2000, 'first');
        const secondRun = instance.run(createContext('wait', key, { maxWait: 5000 }), second.task);
        await delay(50);
        expect(second.calls()).toBe(0);
        first.release();
        await withTimeout(firstRun, 2000, 'first run');
        await withTimeout(second.started, 2000, 'second');
        second.release();
        await withTimeout(secondRun, 2000, 'second run');
        expect(order).toEqual(['first', 'second']);
    });

    it('wait: после maxWait turn выполняется без блокировки', async () => {
        const key = uniqueKey();
        const instance = queue(db);
        const order: string[] = [];
        const first = gatedTask('first', order);
        const second = gatedTask('second', order);
        const firstRun = instance.run(createContext('wait', key), first.task);
        await withTimeout(first.started, 2000, 'first');
        const secondRun = instance.run(createContext('wait', key, { maxWait: 60 }), second.task);
        await withTimeout(second.started, 2000, 'second after deadline');
        first.release();
        second.release();
        await withTimeout(firstRun, 2000, 'first run');
        await withTimeout(secondRun, 2000, 'second run');
    });

    it('serial: локальная FIFO-очередь сохраняет порядок', async () => {
        const key = uniqueKey();
        const instance = queue(db);
        const order: string[] = [];
        const first = gatedTask('first', order);
        const second = gatedTask('second', order);
        const third = gatedTask('third', order);
        const firstRun = instance.run(createContext('serial', key), first.task);
        await withTimeout(first.started, 2000, 'first');
        const secondRun = instance.run(createContext('serial', key), second.task);
        const thirdRun = instance.run(createContext('serial', key), third.task);
        first.release();
        await withTimeout(second.started, 2000, 'second');
        second.release();
        await withTimeout(third.started, 2000, 'third');
        third.release();
        await withTimeout(firstRun, 2000, 'first run');
        await withTimeout(secondRun, 2000, 'second run');
        await withTimeout(thirdRun, 2000, 'third run');
        expect(order).toEqual(['first', 'second', 'third']);
    });

    it('serial: переполнение локальной очереди даёт busyResponse', async () => {
        const key = uniqueKey();
        const instance = queue(db);
        const order: string[] = [];
        const first = gatedTask('first', order);
        const second = gatedTask('second', order);
        const third = gatedTask('third', order);
        const firstRun = instance.run(createContext('serial', key), first.task);
        await withTimeout(first.started, 2000, 'first');
        const secondRun = instance.run(createContext('serial', key, { maxQueue: 1 }), second.task);
        expect(await instance.run(createContext('serial', key, { maxQueue: 1 }), third.task)).toBe(
            'busy',
        );
        expect(third.calls()).toBe(0);
        first.release();
        await withTimeout(firstRun, 2000, 'first run');
        await withTimeout(second.started, 2000, 'second');
        second.release();
        await withTimeout(secondRun, 2000, 'second run');
    });

    it('latest: новый запрос вытесняет ожидающего на другом инстансе', async () => {
        const key = uniqueKey();
        const firstInstance = queue(db);
        const olderInstance = queue(db);
        const newerInstance = queue(db);
        const order: string[] = [];
        const first = gatedTask('first', order);
        const older = gatedTask('older', order);
        const newer = gatedTask('newer', order);
        const firstRun = firstInstance.run(createContext('latest', key), first.task);
        await withTimeout(first.started, 2000, 'first');
        const olderRun = olderInstance.run(createContext('latest', key), older.task);
        await delay(30);
        const newerRun = newerInstance.run(createContext('latest', key), newer.task);
        expect(await withTimeout(olderRun, 2000, 'older')).toBe('busy');
        expect(older.calls()).toBe(0);
        first.release();
        await withTimeout(firstRun, 2000, 'first run');
        await withTimeout(newer.started, 2000, 'newer');
        newer.release();
        await withTimeout(newerRun, 2000, 'newer run');
        expect(order).toEqual(['first', 'newer']);
    });

    it('drain ждёт принятые задачи', async () => {
        const key = uniqueKey();
        const instance = queue(db);
        const order: string[] = [];
        const first = gatedTask('first', order);
        const run = instance.run(createContext('wait', key), first.task);
        await withTimeout(first.started, 2000, 'first');
        let drained = false;
        const drain = instance.drain().then(() => {
            drained = true;
        });
        await delay(30);
        expect(drained).toBe(false);
        first.release();
        await withTimeout(drain, 2000, 'drain');
        await withTimeout(run, 2000, 'run');
        expect(drained).toBe(true);
    });

    it('destroy останавливает очередь, run после destroy отклоняется', async () => {
        const instance = queue(db);
        await instance.destroy();
        await expect(
            instance.run(createContext('wait', uniqueKey()), async () => 'x'),
        ).rejects.toBeInstanceOf(CoordinationUnavailableError);
    });

    it('продление удерживает блокировку длинного handler', async () => {
        const key = uniqueKey();
        const holder = queue(db, { leaseMs: 300, renewMs: 50 });
        const other = queue(db, { leaseMs: 300, renewMs: 50 });
        const order: string[] = [];
        const long = gatedTask('long', order);
        const run = holder.run(createContext('drop', key), long.task);
        await withTimeout(long.started, 2000, 'long');
        await delay(250);
        expect(
            await other.run(createContext('drop', key), async (release) => {
                await release();
                return 'second';
            }),
        ).toBe('busy');
        long.release();
        await withTimeout(run, 2000, 'long run');
        expect(
            await other.run(createContext('drop', key), async (release) => {
                await release();
                return 'second';
            }),
        ).toBe('second');
    });

    it('busy пишет метрику QUEUE_DROPPED и не пускает управляющие символы в лог', async () => {
        const key = `drop\n${uniqueKey()}`;
        const logMetric = jest.fn();
        const logWarn = jest.fn();
        const appContext = createAppContext({ usedMetric: true, logMetric, logWarn });
        const instance = queue(db);
        const order: string[] = [];
        const first = gatedTask('first', order);
        const run = instance.run(createContext('drop', key, {}, appContext), first.task);
        await withTimeout(first.started, 2000, 'first');
        await instance.run(createContext('drop', key, {}, appContext), async () => 'second');
        expect(logMetric).toHaveBeenCalledWith(EMetric.QUEUE_DROPPED, 1, {
            platform: 'sqlite-test',
            reason: 'drop',
        });
        expect(logWarn).toHaveBeenCalledWith(expect.any(String), {
            platform: 'sqlite-test',
            sessionKey: key.replace('\n', ' '),
        });
        first.release();
        await withTimeout(run, 2000, 'first run');
    });

    it('fail-open выполняет turn без блокировки, fail-closed отказывает', async () => {
        const appContext = createAppContext();
        const open = queue(brokenKnex(), {
            autoCreateTables: false,
            failurePolicy: 'fail-open',
        });
        const result = await open.run(
            createContext('drop', 'open', {}, appContext),
            async (release) => {
                await release();
                return 'done';
            },
        );
        expect(result).toBe('done');
        const closed = queue(brokenKnex(), {
            autoCreateTables: false,
            failurePolicy: 'fail-closed',
        });
        await expect(
            closed.run(createContext('drop', 'closed', {}, appContext), async () => 'no'),
        ).rejects.toBeInstanceOf(CoordinationUnavailableError);
    });
});
