const axios = require('axios');
const crypto = require('crypto');
const dotenv = require('dotenv');
const Redis = require('ioredis');
const config = require('../config');

dotenv.config();

const SETTINGS_KEY = 'whatsapp:sending_rules';
const RESULT_KEY = 'delayed_log:whatsapp_result';
const RESULT_TTL_SECONDS = 7 * 86400;
const WIB_OFFSET_MS = 7 * 3600 * 1000;
const DAY_MS = 86400 * 1000;
const FAILURES_BEFORE_PAUSE = 5;
const READY_WAIT_MS = 45000;
const OTP_READY_WAIT_MS = 10000;
const OTP_MIN_LIFETIME_SECONDS = 60;
const POLL_MS = 15000;
const SHORT_DELAY_MS = 5000;
const HOLD_RETRY_MS = 5 * 60 * 1000;
const HOLD_MAX_MS = 30 * 60 * 1000;
const RESERVE_LUA = `
local now = tonumber(ARGV[1])
local isOtp = ARGV[9] == '1'
local sameText = redis.call('GET', KEYS[4])
if sameText and sameText ~= ARGV[12] then return {'duplicate', 0} end
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - 86400000)
if not isOtp and redis.call('ZCOUNT', KEYS[1], now - 1800000, '+inf') >= tonumber(ARGV[3]) then return {'limit_30_minutes', 0} end
if not isOtp and redis.call('ZCOUNT', KEYS[1], now - 18000000, '+inf') >= tonumber(ARGV[4]) then return {'limit_5_hours', 0} end
if redis.call('ZCOUNT', KEYS[1], ARGV[6], '+inf') >= tonumber(ARGV[5]) then return {'limit_day', 0} end
local perRecipient = tonumber(ARGV[7])
if not isOtp and perRecipient > 0 and tonumber(redis.call('GET', KEYS[3]) or '0') >= perRecipient then return {'limit_recipient', 0} end
if isOtp and tonumber(redis.call('GET', KEYS[6]) or '0') >= tonumber(ARGV[11]) then return {'limit_otp', 0} end
local nextAt = tonumber(redis.call('GET', isOtp and KEYS[5] or KEYS[2]) or '0')
if nextAt > now then return {'delay', nextAt - now} end
redis.call('ZADD', KEYS[1], now, ARGV[8])
redis.call('PEXPIRE', KEYS[1], 86400000)
local otpDelay = tonumber(ARGV[10])
local wait = tonumber(ARGV[2])
if isOtp then
  wait = math.max(otpDelay, tonumber(redis.call('GET', KEYS[2]) or '0') - now)
  if redis.call('INCR', KEYS[6]) == 1 then redis.call('EXPIRE', KEYS[6], 3600) end
else
  redis.call('INCR', KEYS[3])
  redis.call('EXPIRE', KEYS[3], 172800)
end
redis.call('SET', KEYS[2], now + wait, 'PX', wait + 1000)
redis.call('SET', KEYS[5], now + otpDelay, 'PX', otpDelay + 1000)
redis.call('SET', KEYS[4], ARGV[12], 'PX', 600000)
return {'ok', 0}
`;

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

class WhatsAppService {
    constructor(redisInstance = null) {
        this.defaultBaseUrl = process.env.WHATSAPP_API_URL || 'http://localhost:7827';
        this.redis = redisInstance || new Redis(config.redis);
        this.queueUrl = `http://localhost:${config.server.port}`;
        this.pollMs = POLL_MS;
        this.readyWaitMs = READY_WAIT_MS;
    }

    sendMessage(payload, context = {}) {
        if (!payload.number) throw new Error('Number is required for WhatsApp message');
        return this._run(payload, String(payload.number), false, context);
    }

    sendGroupMessage(payload, context = {}) {
        if (!payload.groupId) throw new Error('Group ID is required for WhatsApp group message');
        return this._run(payload, String(payload.groupId), true, context);
    }

    async _run(payload, target, isGroup, context) {
        const baseUrl = payload.baseUrl || this.defaultBaseUrl;
        const outcome = await this._attempt(payload, target, isGroup, baseUrl, context);

        if (outcome.status === 'waiting') {
            await this._throwHeld(payload, target, baseUrl, outcome, context);
        }

        await this._report(payload, target, baseUrl, outcome);
        if (payload.isOtp && outcome.status !== 'sent') {
            await this._requestEmailCopy(payload);
        }
        console.log(`[WhatsApp] ${outcome.status}${outcome.reason ? ` (${outcome.reason})` : ''} ref ${payload.reference || '-'}`);

        if (outcome.status === 'failed') {
            const error = new Error(`WhatsApp failed: ${outcome.reason}${outcome.detail ? ` - ${outcome.detail}` : ''}`);
            error.permanent = true;
            if (!payload.isOtp) error.hold = { reason: outcome.reason, detail: outcome.detail, needsAction: true };
            throw error;
        }

        return { success: outcome.status === 'sent', ...outcome };
    }

    async _attempt(payload, target, isGroup, baseUrl, context) {
        const holdKey = this._holdKey(baseUrl, isGroup);
        if (!payload.isOtp) {
            const held = JSON.parse(await this.redis.get(holdKey) || 'null');
            if (held && held.until > Date.now()) return { status: 'waiting', ...held };
        }

        while (true) {
            let settings;
            try {
                settings = await this._readSettings();
            } catch (error) {
                console.error('[WhatsApp] Settings could not be read:', error.message);
                return this._hold(payload, 'settings_unavailable', holdKey);
            }

            const blocked = this._blockedBySettings(settings, payload);
            if (blocked) return this._hold(payload, blocked, holdKey, blocked === 'off_hours' ? this._nextHour() : undefined);

            const engine = await this._engineState(baseUrl, payload.isOtp ? OTP_READY_WAIT_MS : this.readyWaitMs);
            const useWablas = !engine.ready;
            if (!isGroup && await this._consentIsGone(payload, target, engine)) {
                return { status: 'skipped', reason: 'no_consent' };
            }
            const offlineReason = engine.paused ? 'paused' : 'engine_offline';
            if (useWablas && (!isGroup || settings.wablas_fallback_enabled !== 'true')) {
                return this._hold(payload, offlineReason, holdKey);
            }

            const reservation = await this._reserve(engine.sender, target, payload.message, settings, isGroup, payload.isOtp === true, payload.reference);
            if (reservation.result === 'delay') {
                if (!payload.isOtp && reservation.waitMs > SHORT_DELAY_MS) {
                    return this._hold(payload, 'delay', holdKey, Date.now() + reservation.waitMs);
                }
                await sleep(Math.min(reservation.waitMs, this.pollMs));
                continue;
            }
            if (reservation.result === 'duplicate') {
                return { status: 'skipped', reason: 'duplicate' };
            }
            if (reservation.result !== 'ok') {
                const sharedKey = reservation.result === 'limit_recipient' ? null : holdKey;
                return this._hold(payload, reservation.result, sharedKey, await this._limitFreeAt(reservation.result, engine.sender, settings));
            }

            if (context.markSending) {
                try {
                    await context.markSending();
                } catch (error) {
                    await reservation.release();
                    return this._hold(payload, 'interrupted', null);
                }
            }

            const { notSent, ...outcome } = useWablas
                ? await this._sendViaWablas(target, payload.message, isGroup)
                : await this._sendViaEngine(payload, target, isGroup, baseUrl, engine, settings, context);
            if (!notSent || payload.isOtp) return outcome;

            await reservation.release();
            return { ...await this._hold(payload, outcome.reason, null), detail: outcome.detail };
        }
    }

    async _hold(payload, reason, sharedKey, from = Date.now() + HOLD_RETRY_MS) {
        if (payload.isOtp) return { status: 'skipped', reason };

        const now = Date.now();
        const until = Math.ceil(Math.min(Math.max(from, now + 1000), now + HOLD_MAX_MS));
        if (sharedKey) {
            await this.redis.set(sharedKey, JSON.stringify({ reason, until }), 'PX', until - now)
                .catch((error) => console.error('[WhatsApp] Shared hold could not be stored:', error.message));
        }
        return { status: 'waiting', reason, until };
    }

    _holdKey(baseUrl, isGroup) {
        return `whatsapp:hold:${baseUrl.split(':').pop()}:${isGroup ? 'group' : 'user'}`;
    }

    _nextHour(now = Date.now()) {
        return (Math.floor(now / 3600000) + 1) * 3600000 + 1000;
    }

    async _limitFreeAt(reason, sender, settings, now = Date.now()) {
        const windows = { limit_30_minutes: 30 * 60 * 1000, limit_5_hours: 5 * 3600 * 1000 };
        if (!windows[reason]) return this._nextHour(now);

        const rows = await this.redis.zrangebyscore(`whatsapp:sent:${sender}`, now - windows[reason], '+inf', 'WITHSCORES');
        const sentAt = rows.filter((value, index) => index % 2 === 1).map(Number);
        const oldest = sentAt[Math.max(0, sentAt.length - Number(settings[reason]))] || now;
        return oldest + windows[reason] + 1000;
    }

    async _throwHeld(payload, target, baseUrl, { reason, until, detail }, context) {
        if (reason === 'delay') {
            const pause = new Error('WhatsApp message waits for the delay of its sender');
            pause.hold = { reason, until: Math.ceil(until / 1000), pacing: true };
            throw pause;
        }

        if (reason !== context.heldReason) {
            await this._report(payload, target, baseUrl, { status: 'queued', reason });
        }

        const error = new Error(`WhatsApp message waits: ${reason}`);
        error.hold = { reason, detail, until: Math.ceil(until / 1000) };
        error.onNeedsAction = () => this._report(payload, target, baseUrl, { status: 'failed', reason: 'held_too_long' });
        throw error;
    }

    async _readSettings() {
        const raw = await this.redis.get(SETTINGS_KEY);
        if (!raw) throw new Error('SIROUM has not published the sending rules yet');
        return JSON.parse(raw);
    }

    _blockedBySettings(settings, payload, now = Date.now()) {
        if (settings.sending_enabled !== 'true') return 'sending_off';

        if (payload.isOtp) {
            return now / 1000 > Number(payload.expiresAt) - OTP_MIN_LIFETIME_SECONDS ? 'too_old' : null;
        }

        const wib = new Date(now + WIB_OFFSET_MS);
        const day = wib.getUTCDay();
        const hour = wib.getUTCHours();
        if (settings.send_weekdays_only === 'true' && (day === 0 || day === 6)) return 'off_hours';
        if (hour < Number(settings.send_hour_start) || hour >= Number(settings.send_hour_end)) return 'off_hours';

        return null;
    }

    async _engineState(baseUrl, readyWaitMs = this.readyWaitMs) {
        const portKey = `whatsapp:sender_of:${baseUrl.split(':').pop()}`;
        const deadline = Date.now() + readyWaitMs;
        let status = null;

        while (true) {
            try {
                const response = await axios.get(`${baseUrl}/status`, { timeout: 5000 });
                status = response.data || {};
            } catch (error) {
                status = null;
            }
            if (!status || status.ready || status.paused || !status.connecting || Date.now() >= deadline) break;
            await sleep(1500);
        }

        if (status?.ready && status.number) {
            await this.redis.set(portKey, String(status.number));
        }
        const sender = status?.number || await this.redis.get(portKey) || `port-${baseUrl.split(':').pop()}`;

        return { ready: status?.ready === true && !status.paused, paused: Boolean(status?.paused), sender: String(sender) };
    }

    async _consentIsGone(payload, target, engine) {
        if (!payload.sender) return false;
        if (engine.ready && String(payload.sender) !== engine.sender) return true;

        const stoppedAt = Number(await this.redis.get(`whatsapp:stopped:${payload.sender}:${target}`)) || 0;
        return stoppedAt > 0 && (Number(payload.createdAt) || 0) <= stoppedAt;
    }

    async _reserve(sender, target, message, settings, isGroup, isOtp = false, reference = null) {
        const now = Date.now();
        const today = new Date(now + WIB_OFFSET_MS).toISOString().slice(0, 10);
        const dayStart = Math.floor((now + WIB_OFFSET_MS) / DAY_MS) * DAY_MS - WIB_OFFSET_MS;
        const min = Number(settings.delay_min_seconds) * 1000;
        const max = Math.max(min, Number(settings.delay_max_seconds) * 1000);
        const delay = Math.floor(min + Math.random() * (max - min));
        const otpMin = Number(settings.otp_delay_min_seconds) * 1000;
        const otpMax = Math.max(otpMin, Number(settings.otp_delay_max_seconds) * 1000);
        const otpDelay = Math.floor(otpMin + Math.random() * (otpMax - otpMin));
        const dayLimit = isOtp
            ? Number(settings.limit_per_day)
            : Math.max(1, Number(settings.limit_per_day) - (Number(settings.otp_reserve_per_day) || 0));
        const body = String(message).replace(/\s*_Ref:\s*#[a-zA-Z0-9]+_\s*$/i, '');
        const hash = crypto.createHash('sha1').update(`${target}|${body}`).digest('hex');

        const sentKey = `whatsapp:sent:${sender}`;
        const recipientKey = `whatsapp:recipient:${target}:${today}`;
        const dedupeKey = `whatsapp:dedupe:${hash}`;
        const member = `${now}-${crypto.randomBytes(4).toString('hex')}`;

        const [result, waitMs] = await this.redis.eval(
            RESERVE_LUA, 6,
            sentKey, `whatsapp:next_at:${sender}`, recipientKey, dedupeKey,
            `whatsapp:otp_next_at:${sender}`, `whatsapp:otp_count:${target}`,
            now, delay, settings.limit_30_minutes, settings.limit_5_hours, dayLimit, dayStart,
            isGroup ? 0 : settings.limit_per_recipient_day, member,
            isOtp ? 1 : 0, otpDelay, settings.limit_otp_per_hour, reference || member
        );

        const release = () => this.redis.multi().zrem(sentKey, member).decr(recipientKey).del(dedupeKey).exec();

        return { result, waitMs: Number(waitMs), release };
    }

    async _sendViaEngine(payload, target, isGroup, baseUrl, engine, settings, context = {}) {
        const failKey = `whatsapp:failures:${engine.sender}`;
        const base = { method: 'engine', sender: engine.sender };

        try {
            const response = isGroup
                ? await axios.post(`${baseUrl}/send-group-message`, { groupId: target, message: payload.message }, { timeout: 90000 })
                : await axios.post(`${baseUrl}/send-message`, { number: target, message: payload.message, waId: payload.waId || undefined }, { timeout: 90000 });

            if (!response.data?.success) throw new Error(response.data?.error || 'Engine did not confirm the message');

            await this.redis.del(failKey);
            return { ...base, status: 'sent', waId: response.data.waId || null, messageId: response.data.messageId || null };
        } catch (error) {
            const code = error.response?.data?.code;
            const detail = error.response?.data?.error || error.message;

            if (code === 'NUMBER_NOT_REGISTERED') {
                return { ...base, status: 'skipped', reason: 'unregistered' };
            }

            const notSent = ['PAUSED', 'NOT_READY'].includes(code) || error.code === 'ECONNREFUSED';
            const isRepeatedCheck = code === 'CHECK_FAILED' && context.heldReason === 'check_failed';
            if (!notSent && !isRepeatedCheck) {
                await this._countFailure(failKey, baseUrl);
            }
            if (isGroup && (notSent || code === 'CHECK_FAILED') && settings.wablas_fallback_enabled === 'true') {
                return this._sendViaWablas(target, payload.message, isGroup);
            }

            if (code === 'CHECK_FAILED' && !payload.isOtp) {
                return { ...base, status: 'failed', reason: 'check_failed', detail, notSent: true };
            }

            return { ...base, status: 'failed', reason: notSent ? 'engine_offline' : 'send_failed', detail, notSent };
        }
    }

    async _countFailure(failKey, baseUrl) {
        const failures = await this.redis.incr(failKey);
        await this.redis.expire(failKey, 86400);
        if (failures < FAILURES_BEFORE_PAUSE) return;

        try {
            await axios.post(`${baseUrl}/pause`, { reason: 'send_failures' }, { timeout: 15000 });
            await this.redis.del(failKey);
            console.error(`[WhatsApp] Engine paused after ${failures} failed sends in a row`);
        } catch (error) {
            console.error('[WhatsApp] Engine could not be paused:', error.message);
        }
    }

    async _sendViaWablas(target, message, isGroup) {
        const token = process.env.WABLAS_TOKEN || '';
        const secret = process.env.WABLAS_SECRET || '';
        const baseUrl = (process.env.WABLAS_BASE_URL || 'https://bdg.wablas.com/api').replace(/\/v2\/?$/, '').replace(/\/$/, '');
        const base = { method: 'wablas', sender: 'wablas' };

        if (!token || !secret) {
            return { ...base, status: 'failed', reason: 'wablas_failed', detail: 'Wablas credentials not configured', notSent: true };
        }

        try {
            const response = await axios.post(`${baseUrl}/v2/send-message`, {
                data: [{ phone: target, message, isGroup: isGroup ? 'true' : 'false' }]
            }, {
                timeout: 30000,
                headers: { Authorization: `${token}.${secret}`, 'Content-Type': 'application/json' }
            });
            if (response.data?.status === false) {
                return { ...base, status: 'failed', reason: 'wablas_failed', detail: response.data.message || 'Wablas refused the message', notSent: true };
            }

            return { ...base, status: 'sent' };
        } catch (error) {
            return { ...base, status: 'failed', reason: 'wablas_failed', detail: error.response?.data?.message || error.message, notSent: error.response?.status >= 400 && error.response.status < 500 };
        }
    }

    async _requestEmailCopy(payload) {
        if (!payload.onFailure) return;
        try {
            await axios.post(`${this.queueUrl}/api/jobs`, payload.onFailure, { timeout: 10000 });
        } catch (error) {
            console.error('[WhatsApp] E-mail copy could not be requested:', error.message);
        }
    }

    async _report(payload, target, baseUrl, outcome) {
        try {
            await this.redis.lpush(RESULT_KEY, JSON.stringify({
                ...outcome,
                reference: payload.reference || null,
                target,
                usedStoredId: Boolean(payload.waId),
                port: Number(baseUrl.split(':').pop()) || null,
                message: payload.message,
                at: Math.floor(Date.now() / 1000),
            }));
            await this.redis.expire(RESULT_KEY, RESULT_TTL_SECONDS);
        } catch (error) {
            console.error('[WhatsApp] Result could not be stored:', error.message);
        }
    }
}

module.exports = WhatsAppService;