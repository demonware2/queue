const dns = require('dns');
dns.setServers(['8.8.8.8', '1.1.1.1', '8.8.4.4']);

const Redis = require('ioredis');
const config = require('./config');
const axios = require('axios');
const minimist = require('minimist');
const EmailService = require('./services/email-service');
const CronjobService = require('./services/cronjob-service');
const WhatsAppService = require('./services/whatsapp-service');
const DocConverterService = require('./services/doc-converter-service');
const WebhookService = require('./services/webhook-service');
const DelayedInputService = require('./services/delayed-input-service');
const TelegramService = require('./services/telegram-service');
const DiscordService = require('./services/discord-service');
const PushNotificationService = require('./services/push-notification-service');
const BackupService = require('./services/backup-service');
const GitDeployService = require('./services/git-deploy-service');
const WebCrawlService = require('./services/web-crawl-service');
const LiteLlmService = require('./services/lite-llm-service');
const ZoomDriveService = require('./services/zoom-drive-service');
const ZoomScanService = require('./services/zoom-scan-service');
const YouTubeService = require('./services/youtube-service');
const GeneralService = require('./services/general-service');
const logger = require('./services/logger');
const sqlite3 = require('sqlite3');
const { open } = require('sqlite');

const args = minimist(process.argv.slice(2));
const workerId = args.id;
const workerType = args.type;

if (!workerId || !workerType) {
    console.error('Worker ID and type are required');
    process.exit(1);
}

const redis = new Redis(config.redis);

let emailService = null;
let cronjobService = null;
let healthCheckInterval = null;
let whatsAppService = null;
let docConverterService = null;
let webhookService = null;
let delayedInputService = null;
let telegramService = null;
let discordService = null;
let pushNotificationService = null;
let backupService = null;
let gitDeployService = null;
let webCrawlService = null;
let liteLlmService = null;
let zoomDriveService = null;
let zoomScanService = null;
let youTubeService = null;
let generalService = null;
let keepRunning = true;

function safeStringify(value, opts = {}) {
    const { maxDepth = 5, maxChars = 20000 } = opts;
    const seen = new WeakSet();

    function helper(val, depth) {
        if (depth > maxDepth) return '[MaxDepth]';
        if (val === null) return null;
        const t = typeof val;
        if (t === 'string' || t === 'number' || t === 'boolean') return val;
        if (t === 'bigint') return String(val);
        if (t === 'undefined' || t === 'function' || t === 'symbol') return `[${t}]`;
        if (t === 'object') {
            if (seen.has(val)) return '[Circular]';
            seen.add(val);
            if (Array.isArray(val)) return val.map(v => {
                try { return helper(v, depth + 1); } catch (e) { return `[Error: ${e.message}]`; }
            });
            const out = {};
            for (const k of Object.keys(val)) {
                try {
                    out[k] = helper(val[k], depth + 1);
                } catch (e) {
                    out[k] = `[Error: ${e.message}]`;
                }
            }
            return out;
        }
        return val;
    }

    try {
        let s = JSON.stringify(helper(value, 0));
        if (s.length > maxChars) s = s.slice(0, maxChars) + '...';
        return s;
    } catch (e) {
        try { return String(value); } catch (_) { return '[Unserializable]'; }
    }
}

function setupEmailHealthCheck() {
    if (!emailService) return;
    if (!healthCheckInterval) {
        logger.info(`Worker ${workerId}: Starting periodic email service health checks`);
        healthCheckInterval = setInterval(async () => {
            try {
                logger.debug(`Worker ${workerId}: Checking email service health across modules...`);
                await emailService.checkServiceHealth();
            } catch (error) {
                logger.warn(`Worker ${workerId}: Email health check error: ${error.message}`);
            }
        }, 30 * 60 * 1000);
    }
}

let configSub = null;

if (workerType === config.jobTypes.EMAIL) {
    emailService = new EmailService(redis);
    configSub = redis.duplicate();
    configSub.subscribe('config:email-updated');
    configSub.on('message', async (channel, message) => {
        if (channel === 'config:email-updated' && emailService) {
            try {
                const data = JSON.parse(message);
                const targetModule = data.module || 'Global';
                logger.info(`Worker ${workerId}: Received email config reload event for module '${targetModule}'`);
                await emailService.init(targetModule);
                logger.info(`Worker ${workerId}: Email config for module '${targetModule}' re-initialized successfully`);
            } catch (err) {
                logger.warn(`Worker ${workerId}: Error reloading email config: ${err.message}`);
            }
        }
    });
}

if (workerType === config.jobTypes.CRONJOB) {
    cronjobService = new CronjobService();
}

if (workerType === config.jobTypes.BACKUP) {
    backupService = new BackupService();
}

if ([config.jobTypes.WHATSAPP, config.jobTypes.WHATSAPP_OTP].includes(workerType)) {
    whatsAppService = new WhatsAppService(redis);
}

if (workerType === config.jobTypes.DOC_CONVERT) {
    docConverterService = new DocConverterService(redis);
}

if (workerType === config.jobTypes.WEBHOOK) {
    webhookService = new WebhookService(redis);
}

if (workerType === config.jobTypes.DELAYED_INPUT) {
    delayedInputService = new DelayedInputService(redis);
}

if (workerType === config.jobTypes.TELEGRAM) {
    telegramService = new TelegramService(redis);
}

if (workerType === config.jobTypes.DISCORD) {
    discordService = new DiscordService(redis);
}

if (workerType === config.jobTypes.PUSH_NOTIFICATION) {
    pushNotificationService = new PushNotificationService(redis);
}

if (workerType === config.jobTypes.GIT_DEPLOY) {
    gitDeployService = new GitDeployService(redis);
}

if (workerType === config.jobTypes.WEB_CRAWL) {
    webCrawlService = new WebCrawlService();
}

if (workerType === config.jobTypes.LITE_LLM) {
    liteLlmService = new LiteLlmService();
}

if (workerType === config.jobTypes.ZOOM_SYNC_DRIVE) {
    zoomDriveService = new ZoomDriveService(redis);
}

if (workerType === config.jobTypes.ZOOM_SCAN_CLOUD || workerType === config.jobTypes.ZOOM_RESCAN_DRIVE || workerType === config.jobTypes.ZOOM_SCAN_TRASH) {
    zoomScanService = new ZoomScanService();
}

if (workerType === config.jobTypes.YOUTUBE_UPLOAD) {
    youTubeService = new YouTubeService(redis);
}

if (workerType === config.jobTypes.GENERAL || workerType === config.jobTypes.GENERAL_BACKGROUND) {
    generalService = new GeneralService(redis);
}

const API_ENDPOINTS = {
    [config.jobTypes.SMS]: 'http://localhost/ci4/api/sms',
    [config.jobTypes.NOTIFICATION]: 'http://localhost/ci4/api/notification',
};

async function holdJob(job, hold) {
    const response = await untilStored(job, () => axios.post(`http://localhost:${config.server.port}/api/jobs/${job.id}/hold`, hold, { timeout: 10000 }));
    if (!response) return null;

    logger.info(`Worker ${workerId}: job ${job.id} is ${response.data.status || 'no longer running'} (${hold.reason})`);
    return response.data.status;
}

async function untilStored(job, request) {
    let delayMs = 5000;
    while (keepRunning) {
        try {
            return await request();
        } catch (error) {
            logger.warn(`Worker ${workerId}: outcome of job ${job.id} could not be stored yet: ${error.message}`);
            await new Promise(r => setTimeout(r, delayMs));
            delayMs = Math.min(delayMs * 2, 60000);
        }
    }
    return null;
}

const serverPid = process.ppid;
function exitIfServerGone() {
    if (process.ppid === serverPid) return;
    logger.warn(`Worker ${workerId}: queue server ${serverPid} is gone, stopping`);
    process.exit(1);
}

if ([...config.hold.types, config.jobTypes.WHATSAPP_OTP].includes(workerType)) {
    setInterval(exitIfServerGone, 2000);
}

function messageContext(job) {
    let note = {};
    try {
        note = JSON.parse(job.result) || {};
    } catch (e) {
        note = {};
    }

    return {
        heldReason: note.reason || null,
        markSending: () => {
            exitIfServerGone();
            return axios.post(`http://localhost:${config.server.port}/api/jobs/${job.id}/sending`, {}, { timeout: 10000 });
        },
    };
}

async function processJob(job, preclaimed = false) {
    const recovery = (job.payload && job.payload._recovery) || {};
    if (job.payload && job.payload._recovery !== undefined) {
        const { _recovery, ...servicePayload } = job.payload;
        job.payload = servicePayload;
    }

    logger.debug(`Worker ${workerId} starting to process job ${job.id} of type ${job.type}`);
    logger.debug(`Job payload: ${safeStringify(job.payload)}`);

    try {
        logger.info(`Worker ${workerId} processing job ${job.id} of type ${job.type}`);

        if (!preclaimed) {
            try {
                await axios.patch(`http://localhost:${config.server.port}/api/jobs/${job.id}`, {
                    status: 'processing',
                    workerId
                });
                logger.debug(`Job ${job.id} marked as processing`);
            } catch (patchError) {
                logger.warn(`Error updating job status: ${patchError.message}`);
                throw patchError;
            }
        } else {
            logger.debug(`Job ${job.id} already claimed as processing`);
        }

        try {
            await axios.patch(`http://localhost:${config.server.port}/api/workers/${workerId}`, {
                status: 'busy'
            });
            logger.debug(`Worker ${workerId} marked as busy`);
        } catch (workerError) {
            logger.warn(`Error updating worker status: ${workerError.message}`);
            throw workerError;
        }

        let result;

        if (job.type === config.jobTypes.GIT_DEPLOY && gitDeployService) {
            logger.info(`Starting Git deployment execution for branch: ${job.payload.branch}`);
            try {
                result = await gitDeployService.runGitDeploy(job.payload);
                logger.info(`Git deployment execution completed with exit code: ${result.exitCode}`);
                if (result.exitCode !== 0) {
                    throw new Error(`Git deployment script exited with non-zero code ${result.exitCode}. Error: ${result.error}`);
                }
            } catch (deployError) {
                logger.warn(`Error executing Git deployment: ${deployError.message}`);
                throw deployError;
            }
        } else if (job.type === config.jobTypes.BACKUP && backupService) {
            logger.info(`Starting backup execution for name: ${job.payload.name}`);
            try {
                result = await backupService.runBackup(job.payload, { timeoutHours: recovery.timeoutHours });

                logger.info(`Backup execution completed with exit code: ${result.exitCode}`);
                if (result.exitCode !== 0) {
                    throw new Error(`Backup script exited with non-zero code ${result.exitCode}. Error: ${result.error}`);
                }
            } catch (backupError) {
                logger.warn(`Error executing backup: ${backupError.message}`);
                throw backupError;
            }
        } else if (job.type === config.jobTypes.CRONJOB && cronjobService) {
            logger.info(`Starting cronjob execution for script: ${job.payload.script}`);
            try {
                result = await cronjobService.runScript(job.payload);
                logger.debug(`Cronjob execution completed with result: ${safeStringify(result)}`);

                if (job.payload && job.payload.taskId) {
                    const taskId = job.payload.taskId;
                    logger.debug(`Updating task_scheduler for task ${taskId} to completed`);

                    try {
                        await cronjobService.updateTaskStatus(
                            taskId,
                            'success',
                            result.output + (result.error ? '\n\nErrors:\n' + result.error : '')
                        );
                        logger.debug(`Successfully updated task_scheduler for task ${taskId}`);
                    } catch (taskError) {
                        logger.warn(`Error updating task_scheduler: ${taskError.message}`);
                    }
                }
            } catch (scriptError) {
                logger.warn(`Error running script: ${scriptError.message}`);
                throw scriptError;
            }
        } else if (job.type === config.jobTypes.ZOOM_SYNC_DRIVE) {
            if (!zoomDriveService) {
                zoomDriveService = new ZoomDriveService(redis);
            }
            logger.info('Starting Zoom Drive Sync for recording: ' + (job.payload ? (job.payload.recording_id || job.payload.file_id) : ''));
            result = await zoomDriveService.runSync(job.payload);
        } else if (job.type === config.jobTypes.ZOOM_SCAN_CLOUD) {
            if (!zoomScanService) {
                zoomScanService = new ZoomScanService();
            }
            logger.info('Starting Zoom Cloud Scan for: ' + JSON.stringify(job.payload || {}));
            result = await zoomScanService.runScanCloud(job.payload);
                } else if (job.type === config.jobTypes.ZOOM_SCAN_TRASH) {
            if (!zoomScanService) {
                zoomScanService = new ZoomScanService();
            }
            logger.info('Starting Zoom Trash Scan for: ' + JSON.stringify(job.payload || {}));
            result = await zoomScanService.runScanTrash(job.payload);
        } else if (job.type === config.jobTypes.ZOOM_RESCAN_DRIVE) {
            if (!zoomScanService) {
                zoomScanService = new ZoomScanService();
            }
            logger.info('Starting Zoom Google Drive Rescan for: ' + JSON.stringify(job.payload || {}));
            result = await zoomScanService.runRescanDrive(job.payload);
        } else if (job.type === config.jobTypes.YOUTUBE_UPLOAD) {
            if (!youTubeService) {
                youTubeService = new YouTubeService(redis);
            }
            logger.info('Starting YouTube Upload for recording: ' + (job.payload ? job.payload.recording_id : ''));
            result = await youTubeService.runUpload(job.payload);
        } else if (job.type === config.jobTypes.EMAIL && emailService) {

            if (!job.payload.to || !job.payload.subject || !job.payload.html) {
                throw new Error('Email payload must include "to", "subject", and "html" fields');
            }

            result = await emailService.sendEmail(job.payload, messageContext(job));
        } else if ([config.jobTypes.WHATSAPP, config.jobTypes.WHATSAPP_OTP].includes(job.type) && whatsAppService) {
            if (!job.payload.message) {
                throw new Error('Message is required for WhatsApp');
            }

            if (job.payload.groupId) {
                logger.info(`Starting WhatsApp group message to group ${job.payload.groupId}`);
                result = await whatsAppService.sendGroupMessage(job.payload, messageContext(job));
            } else if (job.payload.number) {
                logger.info(`Starting WhatsApp message to number ${job.payload.number}`);
                result = await whatsAppService.sendMessage(job.payload, messageContext(job));
            } else {
                throw new Error('Either number or groupId must be provided for WhatsApp message');
            }
        } else if (job.type === config.jobTypes.DOC_CONVERT && docConverterService) {
            logger.info(`Starting document conversion for file: ${job.payload.fileHash}`);
            result = await docConverterService.process(job);
        } else if (job.type === config.jobTypes.DELAYED_INPUT && delayedInputService) {
            result = await delayedInputService.process(job.payload);
        } else if (job.type === config.jobTypes.WEBHOOK && webhookService) {
            result = await webhookService.send(job.payload);
        } else if (job.type === config.jobTypes.TELEGRAM && telegramService) {
            result = await telegramService.sendMessage(job.payload);
        } else if (job.type === config.jobTypes.DISCORD && discordService) {
            result = await discordService.sendMessage(job.payload);
        } else if (job.type === config.jobTypes.PUSH_NOTIFICATION && pushNotificationService) {
            result = await pushNotificationService.sendNotification(job.payload);
        } else if (job.type === config.jobTypes.WEB_CRAWL && webCrawlService) {
            logger.info(`Worker ${workerId} starting web crawl for: ${job.payload.uuid || job.payload.batch_id}`);
            try {
                result = await webCrawlService.runCrawl(job.payload);
                logger.info(`Web crawl execution completed with exit code: ${result.exitCode}`);
                if (result.exitCode !== 0) {
                    throw new Error(`Web crawl script exited with non-zero code ${result.exitCode}. Error: ${result.error}`);
                }
            } catch (crawlError) {
                logger.warn(`Error executing web crawl: ${crawlError.message}`);
                throw crawlError;
            }
        } else if (job.type === config.jobTypes.LITE_LLM && liteLlmService) {
            logger.info(`Worker ${workerId} running LiteLLM job: ${job.payload.action}`);
            try {
                result = await liteLlmService.runJob(job.payload);
                logger.info(`LiteLLM job completed with exit code: ${result.exitCode}`);
                if (result.exitCode !== 0) {
                    throw new Error(`LiteLLM job exited with non-zero code ${result.exitCode}. Error: ${result.error}`);
                }
            } catch (liteLlmError) {
                logger.warn(`Error executing LiteLLM job: ${liteLlmError.message}`);
                throw liteLlmError;
            }
        } else if (job.type === config.jobTypes.GENERAL || job.type === config.jobTypes.GENERAL_BACKGROUND) {
            if (!generalService) {
                generalService = new GeneralService(redis);
            }
            logger.info(`Starting general command execution for job ${job.id}`);
            try {
                result = await generalService.runCommand(job.payload);
                logger.debug(`General command completed with result: ${safeStringify(result)}`);
            } catch (cmdError) {
                logger.warn(`Error running general command: ${cmdError.message}`);
                throw cmdError;
            }
        } else if (job.type === config.jobTypes.AI_SANDBOX) {
            logger.info(`Worker ${workerId} forwarding job ${job.id} to AI Sandbox...`);
            const sandboxUrl = process.env.AI_SANDBOX_URL || 'http://localhost:8085/execute';
            const response = await axios.post(sandboxUrl, {
                task_id: String(job.id),
                action: job.payload.action || 'run_prompt',
                api_slug: job.payload.api_slug,
                prompt: job.payload.prompt,
                data: job.payload.data
            }, {
                timeout: 120000
            });
            result = response.data;
        } else {
            const endpoint = API_ENDPOINTS[job.type];
            if (!endpoint) {
                throw new Error(`Unknown job type: ${job.type}`);
            }
            const response = await axios.post(endpoint, job.payload, {
                headers: {
                    'Content-Type': 'application/json',
                    'X-Job-Type': job.type,
                    'X-Worker-ID': workerId
                }
            });
            result = response.data;
        }

        logger.debug(`About to mark job ${job.id} as completed`);
        try {
            const complete = () => axios.patch(`http://localhost:${config.server.port}/api/jobs/${job.id}`, {
                status: 'completed',
                result: result
            });
            const isMessage = [...config.hold.types, config.jobTypes.WHATSAPP_OTP].includes(job.type);
            await (isMessage ? untilStored(job, complete) : complete());
            logger.debug(`Job ${job.id} marked as completed`);
        } catch (completeError) {
            logger.warn(`Error marking job as completed: ${completeError.message}`);
            throw completeError;
        }

        logger.debug(`About to mark worker ${workerId} as idle`);
        try {
            await axios.patch(`http://localhost:${config.server.port}/api/workers/${workerId}`, {
                status: 'idle'
            });
            logger.debug(`Worker ${workerId} marked as idle`);
        } catch (idleError) {
            logger.warn(`Error marking worker as idle: ${idleError.message}`);
        }

        try {
            await redis.publish('worker:job-complete', JSON.stringify({
                jobId: job.id,
                workerId,
                result: result
            }));
            logger.debug(`Published job completion event for job ${job.id}`);
        } catch (pubError) {
            logger.warn(`Error publishing job completion: ${pubError.message}`);
        }

        return result;
    } catch (error) {
        logger.error(`Worker ${workerId} failed to process job ${job.id}: ${error.message}`);
        logger.debug(`Full error: ${error.stack}`);

        try {
            await axios.patch(`http://localhost:${config.server.port}/api/workers/${workerId}`, {
                status: 'idle'
            });
            logger.debug(`Worker ${workerId} marked as idle after failure`);
        } catch (idleError) {
            logger.warn(`Error marking worker as idle after failure: ${idleError.message}`);
        }

        if (error.hold) {
            const status = await holdJob(job, error.hold);
            if (status === 'needs_action' && typeof error.onNeedsAction === 'function') await error.onNeedsAction();
            return;
        }

        try {
            await axios.patch(`http://localhost:${config.server.port}/api/jobs/${job.id}`,
                {
                    status: 'failed',
                    result: { error: error.message },
                    manageRetry: false
                });
            logger.debug(`Job ${job.id} marked as failed`);
        } catch (failError) {
            logger.warn(`Error marking job as failed: ${failError.message}`);
        }

        try {
            await redis.publish('worker:job-failed', JSON.stringify({
                jobId: job.id,
                workerId,
                error: error.message,
                permanent: error.permanent === true
            }));
            logger.debug(`Published job failure event for job ${job.id}`);
        } catch (pubError) {
            logger.warn(`Error publishing job failure: ${pubError.message}`);
        }
    }
}

async function brpopLoop() {
    const queueKey = `jobs:${workerType}`;
    let lastLoopErrorAt = 0;
    let hasWaitingMessages = false;
    while (keepRunning) {
        try {
            const newJob = hasWaitingMessages ? await redis.rpop(queueKey) : null;
            const res = hasWaitingMessages ? newJob && [queueKey, newJob] : await redis.brpop(queueKey, 5);
            if (res && res.length === 2) {
                const jobData = res[1];
                let job;
                try {
                    job = JSON.parse(jobData);
                } catch (e) {
                    logger.warn(`Failed to parse job from Redis: ${e.message}`);
                    continue;
                }
                try {
                    const claimResp = await axios.post(`http://localhost:${config.server.port}/api/jobs/${job.id}/claim`, { workerId });
                    if (claimResp.data && claimResp.data.claimed) {
                        await processJob(job, true);
                    } else {
                        logger.debug(`Skipping job ${job.id}: not pending (already claimed/processed)`);
                    }

                    if (workerType === config.jobTypes.DOC_CONVERT) {
                        logger.debug(`Breathing room: waiting 2 seconds before next job`);
                        await new Promise(r => setTimeout(r, 2000));
                    }

                    if (workerType === config.jobTypes.WEB_CRAWL) {
                        logger.debug(`Breathing room: waiting 3 seconds before next crawl job`);
                        await new Promise(r => setTimeout(r, 3000));
                    }
                } catch (claimErr) {
                    logger.warn(`Claim request failed for job ${job.id}: ${claimErr.message}`);
                }
                continue;
            }

            hasWaitingMessages = false;
            try {
                const response = await axios.get(`http://localhost:${config.server.port}/api/jobs/next/${workerType}`);
                if (response.data && response.data.job) {
                    hasWaitingMessages = config.hold.types.includes(workerType);
                    await processJob(response.data.job);
                }
            } catch (apiErr) {
                logger.debug(`Fallback API check error: ${apiErr.message}`);
            }
        } catch (error) {
            if (!keepRunning) break;
            const now = Date.now();
            if (now - lastLoopErrorAt > 30000) {
                logger.warn(`Worker ${workerId} BRPOP loop error: ${error.message}`);
                lastLoopErrorAt = now;
            }
            await new Promise(r => setTimeout(r, 500));
        }
    }
}

async function main() {
    try {
        if (workerType === config.jobTypes.EMAIL && emailService) {
            const initialized = await emailService.init();
            if (!initialized) {
                throw new Error('Failed to initialize email service');
            }

            setupEmailHealthCheck();

            try {
                const db = await open({
                    filename: process.env.CONFIG_DB_PATH,
                    driver: sqlite3.Database,
                });

                const rows = await db.all("SELECT DISTINCT module FROM email_configuration WHERE module IS NOT NULL");
                const modules = rows
                    .map(r => r.module)
                    .filter(m => m && m !== 'Global');

                if (modules.length) {
                    logger.info(`Worker ${workerId}: Warming up email modules: ${modules.join(', ')}`);
                }

                for (const mod of modules) {
                    try {
                        const ok = await emailService.init(mod);
                        if (!ok) {
                            logger.warn(`Worker ${workerId}: Email module '${mod}' failed to initialize during warmup`);
                        }
                    } catch (e) {
                        logger.warn(`Worker ${workerId}: Error warming up email module '${mod}': ${e.message}`);
                    }
                }

                try {
                    await emailService.init('Global');
                } catch (e) {
                    logger.warn(`Worker ${workerId}: Failed to initialize Global during warmup: ${e.message}`);
                }

                await db.close();
            } catch (warmErr) {
                logger.warn(`Worker ${workerId}: Email warmup skipped due to error: ${warmErr.message}`);
            }
        }

        if (workerType === config.jobTypes.CRONJOB && cronjobService) {
            const initialized = await cronjobService.init();
            if (!initialized) {
                throw new Error('Failed to initialize cronjob service');
            }
            logger.info(`Worker ${workerId}: Cronjob service initialized successfully`);
        }

        if (workerType === config.jobTypes.BACKUP && backupService) {
            const initialized = await backupService.init();
            if (!initialized) {
                throw new Error('Failed to initialize backup service');
            }
            logger.info(`Worker ${workerId}: Backup service initialized successfully`);
        }

        if (workerType === config.jobTypes.GIT_DEPLOY && gitDeployService) {
            const initialized = await gitDeployService.init();
            if (!initialized) {
                throw new Error('Failed to initialize git deploy service');
            }
            logger.info(`Worker ${workerId}: Git deploy service initialized successfully`);
        }

        if (workerType === config.jobTypes.WEB_CRAWL && webCrawlService) {
            const initialized = await webCrawlService.init();
            if (!initialized) {
                throw new Error('Failed to initialize web crawl service');
            }
            logger.info(`Worker ${workerId}: Web crawl service initialized successfully`);
        }

        if (workerType === config.jobTypes.LITE_LLM && liteLlmService) {
            const initialized = await liteLlmService.init();
            if (!initialized) {
                throw new Error('Failed to initialize LiteLLM service');
            }
            logger.info(`Worker ${workerId}: LiteLLM service initialized successfully`);
        }

        logger.info(`Worker ${workerId} (${workerType}) started (BRPOP consumption)`);
        brpopLoop();
    } catch (error) {
        console.error(`Worker ${workerId} initialization error:`, error.message);
        process.exit(1);
    }
}

process.on('SIGTERM', async () => {
    logger.info(`Worker ${workerId} shutting down...`);

    if (healthCheckInterval) {
        clearInterval(healthCheckInterval);
        healthCheckInterval = null;
    }

    if (cronjobService) {
        await cronjobService.shutdown();
    }
    if (backupService) {
        backupService.killAll();
    }
    keepRunning = false;
    if (configSub) {
        await configSub.quit();
    }
    await redis.quit();
    process.exit(0);
});

process.on('SIGINT', async () => {
    logger.info(`Worker ${workerId} shutting down...`);

    if (healthCheckInterval) {
        clearInterval(healthCheckInterval);
        healthCheckInterval = null;
    }

    if (cronjobService) {
        await cronjobService.shutdown();
    }
    if (backupService) {
        backupService.killAll();
    }
    keepRunning = false;
    if (configSub) {
        await configSub.quit();
    }
    await redis.quit();
    process.exit(0);
});

main();