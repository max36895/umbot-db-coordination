import type { Knex } from 'knex';
import { DbDeliveryDedup, DbTurnQueue, coordinationTableNames } from '../../src';
import { createSqlite } from '../helpers/sqlite';

/** Куда бросать ошибку проверки опций. */
function expectTypeError(factory: () => unknown, message: RegExp): void {
    expect(factory).toThrow(TypeError);
    expect(factory).toThrow(message);
}

describe('опции координации', () => {
    let db: Knex;

    beforeAll(() => {
        db = createSqlite();
    });

    afterAll(async () => {
        await db.destroy();
    });

    it('failurePolicy обязательна и проверяется', () => {
        expectTypeError(() => new DbDeliveryDedup(db, {} as never), /failurePolicy обязателен/);
        expectTypeError(
            () => new DbTurnQueue(db, { failurePolicy: 'best-effort' } as never),
            /failurePolicy обязателен/,
        );
    });

    it('scope: непустой и не длиннее 64 символов', () => {
        expectTypeError(
            () => new DbDeliveryDedup(db, { failurePolicy: 'fail-open', scope: '  ' }),
            /scope должен быть непустой строкой/,
        );
        expectTypeError(
            () =>
                new DbDeliveryDedup(db, {
                    failurePolicy: 'fail-open',
                    scope: 'x'.repeat(65),
                }),
            /scope не должен быть длиннее 64/,
        );
    });

    it('tablePrefix: идентификатор SQL, до 24 символов', () => {
        expectTypeError(
            () =>
                new DbDeliveryDedup(db, {
                    failurePolicy: 'fail-open',
                    tablePrefix: 'bad prefix',
                }),
            /tablePrefix может содержать/,
        );
        expectTypeError(
            () =>
                new DbDeliveryDedup(db, {
                    failurePolicy: 'fail-open',
                    tablePrefix: '1st',
                }),
            /tablePrefix может содержать/,
        );
        expectTypeError(
            () =>
                new DbDeliveryDedup(db, {
                    failurePolicy: 'fail-open',
                    tablePrefix: 'x'.repeat(25),
                }),
            /tablePrefix не должен быть длиннее 24/,
        );
        expect(
            () =>
                new DbDeliveryDedup(db, {
                    failurePolicy: 'fail-open',
                    tablePrefix: 'bot_coord',
                }),
        ).not.toThrow();
    });

    it('числовые опции проверяются', () => {
        expectTypeError(
            () =>
                new DbDeliveryDedup(db, {
                    failurePolicy: 'fail-open',
                    commandTimeoutMs: 0,
                }),
            /commandTimeoutMs/,
        );
        expectTypeError(
            () =>
                new DbDeliveryDedup(db, {
                    failurePolicy: 'fail-open',
                    cleanupIntervalMs: -1,
                }),
            /cleanupIntervalMs/,
        );
        expect(
            () =>
                new DbDeliveryDedup(db, {
                    failurePolicy: 'fail-open',
                    cleanupIntervalMs: 0,
                }),
        ).not.toThrow();
        expectTypeError(
            () =>
                new DbDeliveryDedup(db, {
                    failurePolicy: 'fail-open',
                    responseMaxBytes: 65_536,
                }),
            /предел TEXT/,
        );
        expectTypeError(
            () =>
                new DbDeliveryDedup(db, {
                    failurePolicy: 'fail-open',
                    ackMaxBytes: 65_536,
                }),
            /предел TEXT/,
        );
        expect(
            () =>
                new DbDeliveryDedup(db, {
                    failurePolicy: 'fail-open',
                    responseMaxBytes: 65_535,
                }),
        ).not.toThrow();
        expectTypeError(
            () =>
                new DbTurnQueue(db, {
                    failurePolicy: 'fail-open',
                    leaseMs: 100,
                    renewMs: 100,
                }),
            /renewMs должен быть меньше leaseMs/,
        );
        expectTypeError(
            () =>
                new DbTurnQueue(db, {
                    failurePolicy: 'fail-open',
                    leaseMs: 100,
                    renewMs: 60,
                }),
            /половины leaseMs/,
        );
        expectTypeError(
            () =>
                new DbTurnQueue(db, {
                    failurePolicy: 'fail-open',
                    instanceId: 'x'.repeat(101),
                }),
            /instanceId не должен быть длиннее 100/,
        );
    });

    it('boolean-опции проверяются', () => {
        expectTypeError(
            () =>
                new DbDeliveryDedup(db, {
                    failurePolicy: 'fail-open',
                    closeClient: 'yes',
                } as never),
            /closeClient должен быть boolean/,
        );
        expectTypeError(
            () =>
                new DbDeliveryDedup(db, {
                    failurePolicy: 'fail-open',
                    autoCreateTables: 1,
                } as never),
            /autoCreateTables должен быть boolean/,
        );
    });

    it('вместо Knex объект-заглушка отклоняется', () => {
        expectTypeError(
            () =>
                new DbDeliveryDedup({} as never, {
                    failurePolicy: 'fail-open',
                }),
            /ожидается экземпляр Knex/,
        );
    });

    it('имена таблиц собираются из префикса', () => {
        expect(coordinationTableNames()).toEqual({
            deliveries: 'umbot_coordination_deliveries',
            turns: 'umbot_coordination_turns',
        });
        expect(coordinationTableNames('bot')).toEqual({
            deliveries: 'bot_deliveries',
            turns: 'bot_turns',
        });
        expect(() => coordinationTableNames('bad-name')).toThrow(TypeError);
    });
});
