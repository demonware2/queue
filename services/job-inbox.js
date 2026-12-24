const Redis = require('ioredis');
const axios = require('axios');
const config = require('../config');

const RETRY_MIN_MS = 5000;
const RETRY_MAX_MS = 60000;

class JobInbox {
    constructor() {
        this.redis = new Redis(config.redis);
        this.redis.on('error', (error) => console.warn(`JobInbox: Redis error: ${error.message}`));
        this.keepRunning = true;
    }

    async run() {
        const { inbox, taken, rejected } = config.inbox;
        let delayMs = RETRY_MIN_MS;

        while (this.keepRunning) {
            try {
                const entry = await this.redis.lindex(taken, -1) ?? await this.redis.brpoplpush(inbox, taken, 0);
                if (!entry) continue;

                if (!await this.store(entry)) {
                    await this.redis.lpush(rejected, entry);
                }
                await this.redis.lrem(taken, -1, entry);
                delayMs = RETRY_MIN_MS;
            } catch (error) {
                if (!this.keepRunning) return;
                console.warn(`JobInbox: message kept, next try in ${delayMs / 1000}s: ${error.message}`);
                await new Promise((resolve) => setTimeout(resolve, delayMs));
                delayMs = Math.min(delayMs * 2, RETRY_MAX_MS);
            }
        }
    }

    async store(entry) {
        try {
            await axios.post(`http://localhost:${config.server.port}/api/jobs`, JSON.parse(entry), { maxBodyLength: Infinity });
            return true;
        } catch (error) {
            const isRefused = error instanceof SyntaxError || (error.response?.status >= 400 && error.response.status < 500);
            if (!isRefused) throw error;
            console.error(`JobInbox: message refused, kept in ${config.inbox.rejected}: ${error.response?.data?.error || error.message}`);
            return false;
        }
    }

    stop() {
        this.keepRunning = false;
        this.redis.disconnect();
    }
}

module.exports = JobInbox;