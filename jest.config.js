/** Jest: SQLite-интеграция держит один файл БД, поэтому воркеры последовательны. */
module.exports = {
    preset: 'ts-jest',
    testEnvironment: 'node',
    testMatch: ['<rootDir>/tests/**/*.test.ts'],
    testTimeout: 30_000,
    maxWorkers: 1,
    transform: {
        '^.+\\.ts$': ['ts-jest', { tsconfig: 'tsconfig.json' }],
    },
};
