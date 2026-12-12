/**
 * БД не ответила за отведённое время или запрос завершился ошибкой.
 * Очередь при `failurePolicy: 'fail-closed'` пробрасывает её в ядро —
 * платформа получает 500 и повторяет доставку.
 */
export class CoordinationUnavailableError extends Error {
    /** true — истёк предел ожидания: запрос мог выполниться */
    readonly timeout: boolean;

    /**
     * @param message Описание операции, которая не удалась
     * @param options Причина (ошибка драйвера БД или тайм-аут)
     */
    constructor(message: string, options?: { cause?: unknown; timeout?: boolean }) {
        super(message, options);
        this.name = 'CoordinationUnavailableError';
        this.timeout = options?.timeout ?? false;
    }
}
