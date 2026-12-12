import { createHash } from 'node:crypto';

/** Предел длины платформы в диагностической колонке. */
const MAX_LABEL_LENGTH = 128;

/**
 * Ключ записи в таблице координации. Платформа и ключ разговора приходят
 * из payload (у Алисы и SmartApp подписи нет): хэш не даёт потоку новых
 * идентификаторов раздувать индексы и обходить ограничения длины ключа.
 * @param platform Платформа
 * @param key Ключ доставки или разговорной сессии
 * @returns sha256 в hex
 */
export function hashCoordinationKey(platform: string, key: string): string {
    return createHash('sha256').update(`${platform}\u001f${key}`, 'utf8').digest('hex');
}

/**
 * Хэш тела запроса для ключа доставки без проверенной подписи. Тело не
 * склеивается с платформой: на пути вебхука это лишняя копия до 1 МБ.
 * @param body Тело запроса или событие batch-конверта
 * @returns sha256 в hex
 */
export function hashCoordinationBody(body: string): string {
    return createHash('sha256').update(body, 'utf8').digest('hex');
}

/**
 * Ограничивает диагностическое значение. В ключах таблиц участвует только
 * хэш, поэтому обрезанная платформа на корректность не влияет.
 * @param value Значение
 * @returns Значение не длиннее предела
 */
export function boundedLabel(value: string): string {
    return value.length <= MAX_LABEL_LENGTH ? value : value.slice(0, MAX_LABEL_LENGTH);
}
