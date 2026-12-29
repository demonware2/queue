const crypto = require('crypto');
const axios = require('axios');
const nodemailer = require('nodemailer');
const sqlite3 = require('sqlite3');
const { open } = require('sqlite');
const config = require('../config');

const DEFAULT_MODULE = 'Global';
const REST_SECONDS = { slow_down: 900, login_refused: 3600, server_down: 300 };
const DAILY_REST_SECONDS = [21600, 43200, 86400];
const RETRY_MS = 5 * 60 * 1000;
const RECIPIENT_RETRY_MS = 15 * 60 * 1000;
const URGENT_RETRY_MS = 60 * 1000;
const MAX_WAIT_MS = 30 * 60 * 1000;

const RESERVE_SCRIPT = `
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', tonumber(ARGV[1]) - 86400000)
local used = redis.call('ZCARD', KEYS[1])
local limit = tonumber(ARGV[2])
local count = tonumber(ARGV[3])
if limit > 0 and used + count > limit then
    local oldest = redis.call('ZRANGE', KEYS[1], used + count - limit - 1, used + count - limit - 1, 'WITHSCORES')
    if oldest[2] then return {0, tonumber(oldest[2]) + 86400000} end
    return {0, tonumber(ARGV[1]) + 86400000}
end
for i = 1, count do redis.call('ZADD', KEYS[1], ARGV[1], ARGV[4] .. ':' .. i) end
redis.call('PEXPIRE', KEYS[1], 90000000)
return {1, 0}`;

const isDailyLimit = (reply) => /\b[45]\.4\.5\b|daily .{0,40}(limit|quota)|sending (limit|quota)|(limit|quota) exceeded/i.test(reply);

function classify(stage, reply) {
    const match = /^\D{0,3}([45]\d\d)\b/.exec(reply);
    const code = match ? Number(match[1]) : 0;
    const isTemporary = code < 500;
    const isAboutRecipient = /\b[45]\.[12]\.\d+\b|mailbox|over ?quota|storage/i.test(reply);

    if (code === 0) {
        return stage === 'content'
            ? { action: 'stop', reason: 'delivery_uncertain', rest: null }
            : { action: 'switch', reason: 'mail_server_down', rest: 'server_down' };
    }
    if (stage === 'auth' || stage === 'from') {
        const isDaily = isDailyLimit(reply);
        const rest = isDaily ? 'daily_limit' : (isTemporary ? 'slow_down' : 'login_refused');
        return { action: 'switch', reason: isDaily ? 'mail_quota_full' : 'mail_server_refused', rest };
    }
    if (!isAboutRecipient && isDailyLimit(reply)) return { action: 'switch', reason: 'mail_quota_full', rest: 'daily_limit' };

    if (stage === 'to') {
        if (isAboutRecipient) return { action: 'stop', reason: isTemporary ? 'mail_server_refused' : 'recipient_refused', rest: null };
        if (isTemporary) return { action: 'switch', reason: 'mail_server_refused', rest: 'slow_down' };
        return /\b5\.\d+\.\d+\b|relay|denied|policy|spam|block|too many/i.test(reply)
            ? { action: 'switch', reason: 'mail_server_refused', rest: null }
            : { action: 'stop', reason: 'recipient_refused', rest: null };
    }
    if (stage === 'connect') return { action: 'switch', reason: 'mail_server_down', rest: isTemporary ? 'slow_down' : 'server_down' };

    return isTemporary
        ? { action: 'switch', reason: 'mail_server_refused', rest: 'slow_down' }
        : { action: 'stop', reason: 'content_refused', rest: null };
}

function countRecipients({ to, cc, bcc }) {
    return [to, cc, bcc].flat().flatMap((value) => String(value || '').split(',')).filter((address) => address.trim() !== '').length || 1;
}

class EmailAccounts {
    constructor(redis, configDbPath) {
        this.redis = redis;
        this.configDbPath = configDbPath;
    }

    async getAccounts(module) {
        const db = await open({ filename: this.configDbPath, driver: sqlite3.Database });
        try {
            await db.run('PRAGMA busy_timeout = 5000');
            const table = await db.get("SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'email_module_accounts'");
            if (!table) return [];

            const sql = `SELECT B.*, A.sort_order FROM email_module_accounts A JOIN email_accounts B ON B.id = A.account_id
                         WHERE A.module = ? AND B.is_active = 1 AND B.deleted_at IS NULL ORDER BY A.sort_order`;
            const accounts = await db.all(sql, [module]);
            return accounts.length ? accounts : await db.all(sql, [DEFAULT_MODULE]);
        } finally {
            await db.close();
        }
    }

    async send(accounts, mail, { isUrgent = false, beforeSending = async () => {}, log = async () => {} } = {}) {
        const count = countRecipients(mail);
        const waits = [];
        let last = null;
        let isMarked = false;

        for (const account of accounts) {
            const rest = await this._getRest(account.uuid);
            if (rest) {
                waits.push(rest.until * 1000);
                continue;
            }

            const token = crypto.randomBytes(12).toString('hex');
            const reservation = await this._reserve(account, count, isUrgent, token);
            if (!reservation.isReserved) {
                waits.push(reservation.until);
                continue;
            }

            if (!isMarked) {
                try {
                    await beforeSending();
                } catch (error) {
                    await this._refund(account.uuid, count, token);
                    throw this._held(error, 'interrupted', Date.now() + (isUrgent ? URGENT_RETRY_MS : RETRY_MS));
                }
                isMarked = true;
            }

            const attempt = await this._attempt(account, mail);
            if (attempt.info) {
                await this.redis.del(this._key(account.uuid, 'rest'), this._key(account.uuid, 'strikes'));
                await log(account, null, attempt.info);
                return { account, info: attempt.info };
            }

            const failure = attempt.failure;
            last = { error: attempt.error, reason: failure.reason };
            await log(account, attempt.error, null);

            if (failure.reason !== 'delivery_uncertain') await this._refund(account.uuid, count, token);
            waits.push(Date.now() + (failure.rest ? await this._rest(account, failure.rest, attempt.reply) * 1000 : RETRY_MS));

            if (failure.action === 'stop') {
                const needsAction = failure.reason !== 'mail_server_refused';
                throw this._held(attempt.error, failure.reason, Date.now() + RECIPIENT_RETRY_MS, needsAction);
            }
        }

        const longest = isUrgent ? URGENT_RETRY_MS : MAX_WAIT_MS;
        const until = Math.min(Math.min(...waits), Date.now() + longest);
        throw this._held(last ? last.error : new Error('All e-mail accounts are resting or used up'), last ? last.reason : 'mail_quota_full', until);
    }

    async _attempt(account, mail) {
        let stage = 'connect';
        const watch = (entry, message) => {
            const line = String(message);
            if (entry.tnx === 'client') {
                if (/^(AUTH|MAIL FROM|RCPT TO|DATA)/i.test(line)) {
                    stage = { AUTH: 'auth', MAIL: 'from', RCPT: 'to', DATA: 'data' }[line.slice(0, 4).toUpperCase()];
                }
            } else if (entry.tnx === 'server' && stage === 'data' && line.startsWith('354')) {
                stage = 'content';
            }
        };
        const ignore = () => {};
        const transporter = nodemailer.createTransport({
            host: account.smtp_host,
            port: account.smtp_port,
            secure: account.smtp_crypto === 'ssl',
            requireTLS: account.smtp_crypto === 'tls',
            auth: { user: account.smtp_user, pass: account.smtp_pass },
            connectionTimeout: 20000,
            greetingTimeout: 20000,
            socketTimeout: 120000,
            transactionLog: true,
            logger: { level: ignore, trace: ignore, debug: watch, info: ignore, warn: ignore, error: ignore, fatal: ignore },
        });

        try {
            return { info: await transporter.sendMail({ ...mail, from: { name: account.from_name, address: account.from_email } }) };
        } catch (error) {
            const reply = String(error.response || '');
            let failure = classify(stage, reply);
            if (!reply && error.code === 'EAUTH') failure = { action: 'switch', reason: 'mail_server_refused', rest: 'login_refused' };
            if (!reply && error.code === 'EENVELOPE') failure = { action: 'stop', reason: 'recipient_refused', rest: null };
            return { error, failure, reply: reply || error.message };
        } finally {
            transporter.close();
        }
    }

    _held(error, reason, until, needsAction = false) {
        error.hold = { reason, needsAction, detail: error.message, until: Math.ceil(until / 1000) };
        return error;
    }

    async _reserve(account, count, isUrgent, token) {
        let limit = Number(account.daily_limit) || 0;
        if (limit > 0 && !isUrgent) limit = Math.max(1, limit - (Number(account.security_reserve) || 0));

        const [reserved, until] = await this.redis.eval(RESERVE_SCRIPT, 1, this._key(account.uuid, 'sent'), Date.now(), limit, count, token);
        return { isReserved: Number(reserved) === 1, until: Number(until) };
    }

    async _refund(uuid, count, token) {
        await this.redis.zrem(this._key(uuid, 'sent'), ...Array.from({ length: count }, (_, index) => `${token}:${index + 1}`));
    }

    async _getRest(uuid) {
        const value = await this.redis.get(this._key(uuid, 'rest'));
        const rest = value ? JSON.parse(value) : null;
        return rest && rest.until * 1000 > Date.now() ? rest : null;
    }

    async _rest(account, reason, detail) {
        let seconds = REST_SECONDS[reason];
        if (reason === 'daily_limit') {
            const strikes = await this.redis.incr(this._key(account.uuid, 'strikes'));
            await this.redis.expire(this._key(account.uuid, 'strikes'), 172800);
            seconds = DAILY_REST_SECONDS[Math.min(strikes, DAILY_REST_SECONDS.length) - 1];
        }

        const rest = { reason, until: Math.floor(Date.now() / 1000) + seconds, detail: String(detail || '').slice(0, 200) };
        await this.redis.setex(this._key(account.uuid, 'rest'), seconds, JSON.stringify(rest));
        if (reason === 'daily_limit' || reason === 'login_refused') await this._notify(account.uuid);
        return seconds;
    }

    async _notify(uuid) {
        try {
            const day = new Date().toLocaleDateString('sv-SE');
            await axios.post(`http://localhost:${config.server.port}/api/jobs`, {
                type: config.jobTypes.GENERAL,
                payload: { command: 'email:notify-account', args: [uuid], max_timeout: 120 },
                idempotencyKey: `email-account:${uuid}:${day}`,
            }, { timeout: 10000 });
        } catch (error) {
            console.error('Notice about an e-mail account could not be created:', error.message);
        }
    }

    _key(uuid, name) {
        return `email:account:${uuid}:${name}`;
    }
}

module.exports = EmailAccounts;
module.exports.classify = classify;