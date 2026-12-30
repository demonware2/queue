const axios = require('axios');
const config = require('../config');
const logger = require('./logger');

const API_URL = 'https://discord.com/api/v10';
const USER_AGENT = 'DiscordBot (https://discord.com, 1.0)';
const RESULT_KEY = 'delayed_log:discord_result';
const RESULT_TTL_SECONDS = 7 * 86400;
const CHANNEL_DELAY_MS = 1000;
const MAX_WAIT_SECONDS = 30;
const MAX_ATTEMPTS = 3;

class DiscordService {
    constructor(redis, { apiUrl = API_URL, queueUrl = `http://localhost:${config.server.port}` } = {}) {
        this.redis = redis;
        this.apiUrl = apiUrl;
        this.queueUrl = queueUrl;
    }

    async sendMessage(payload) {
        const { token, channelId, body, reference } = payload;
        if (!token || !body || !/^\d+$/.test(String(channelId))) {
            const error = new Error('Discord token, channelId and body are required in payload');
            error.permanent = true;
            throw error;
        }

        let response;
        for (let attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
            await this._waitForTurn(channelId);
            response = await this._post(token, channelId, body);

            const wait = Number(response.data?.retry_after) || 1;
            if (response.status !== 429 || wait > MAX_WAIT_SECONDS || attempt === MAX_ATTEMPTS) break;

            logger.warn(`[DiscordService] Rate limit (429) on attempt ${attempt}/${MAX_ATTEMPTS}. Sleeping ${wait}s...`);
            await new Promise((resolve) => setTimeout(resolve, wait * 1000));
        }

        await this._report(reference, response);
        await this._requestFlush(payload.onResult);

        if (response.status >= 200 && response.status <= 299) {
            return { success: true, messageId: response.data?.id || null };
        }

        const error = new Error(`Discord answered ${response.status || 'nothing'}: ${response.data?.message || '-'}`);
        error.permanent = response.status !== 0 && response.status !== 429 && response.status < 500;
        throw error;
    }

    async _waitForTurn(channelId) {
        while (await this.redis.set(`discord:turn:${channelId}`, '1', 'PX', CHANNEL_DELAY_MS, 'NX') !== 'OK') {
            await new Promise((resolve) => setTimeout(resolve, 100));
        }
    }

    async _post(token, channelId, body) {
        try {
            const response = await axios.post(`${this.apiUrl}/channels/${channelId}/messages`, body, {
                headers: { Authorization: `Bot ${token}`, 'User-Agent': USER_AGENT },
                timeout: 10000,
                validateStatus: () => true,
            });
            return { status: response.status, data: response.data };
        } catch (error) {
            logger.error(`[DiscordService] No answer from Discord: ${error.code || error.name}`);
            return { status: 0, data: null };
        }
    }

    async _report(reference, response) {
        try {
            const { id, code, message } = response.data || {};
            await this.redis.lpush(RESULT_KEY, JSON.stringify({ reference: reference || null, status: response.status, data: { id, code, message } }));
            await this.redis.expire(RESULT_KEY, RESULT_TTL_SECONDS);
        } catch (error) {
            logger.error(`[DiscordService] Result could not be stored: ${error.message}`);
        }
    }

    async _requestFlush(job) {
        if (!job) return;
        try {
            await axios.post(`${this.queueUrl}/api/jobs`, job, { timeout: 10000 });
        } catch (error) {
            logger.error(`[DiscordService] Result flush could not be requested: ${error.code || error.name}`);
        }
    }
}

module.exports = DiscordService;