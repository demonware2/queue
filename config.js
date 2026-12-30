const config = {
  redis: {
    host: process.env.REDIS_HOST,
    port: process.env.REDIS_PORT,
    password: process.env.REDIS_PASSWORD,
  },
  sqlite: {
    filename: process.env.QUEUE_DB_PATH,
  },
  server: {
    port: process.env.SERVER_PORT,
  },
  jobTypes: {
    EMAIL: 'email',
    WHATSAPP: 'whatsapp',
    WHATSAPP_OTP: 'whatsapp_otp',
    SMS: 'sms',
    NOTIFICATION: 'notification',
    CRONJOB: 'cronjob',
    RETRY: 'retry',
    DOC_CONVERT: 'doc_convert',
    WEBHOOK: 'webhook',
    DELAYED_INPUT: 'delayed_input',
    TELEGRAM: 'telegram',
    DISCORD: 'discord',
    PUSH_NOTIFICATION: 'push_notification',
    AI_SANDBOX: 'ai_sandbox',
    LITE_LLM: 'lite_llm',
    BACKUP: 'backup',
    GIT_DEPLOY: 'git_deploy',
    WEB_CRAWL: 'web_crawl',
    ZOOM_SYNC_DRIVE: 'zoom_sync_drive',
    ZOOM_SCAN_CLOUD: 'zoom_scan_cloud',
    ZOOM_RESCAN_DRIVE: 'zoom_rescan_drive',
    ZOOM_SCAN_TRASH: 'zoom_scan_trash',
    YOUTUBE_UPLOAD: 'youtube_upload',
    GENERAL: 'general',
    GENERAL_BACKGROUND: 'general_background',
  },
  recovery: {
    requeueMaxAgeHours: 3,
    orphanGraceMinutes: 5,
    reaperIntervalMinutes: 5,
  },
  hold: {
    types: ['email', 'whatsapp'],
    defaultDays: 7,
    daysSetting: 'hold_days',
    noticeCommand: 'queue:notify-needs-action',
    maxInterruptions: 3,
  },
  inbox: {
    inbox: 'queue:inbox',
    taken: 'queue:inbox:taken',
    rejected: 'queue:inbox:rejected',
  },
  retry: {
    maxCount: 10,
    minDelayMinutes: 1,
  },
  workerSettings: {
    defaultCount: 1,
    maxCount: 10,
  },
  whatsapp: {
    limitCount: parseInt(process.env.WHATSAPP_LIMIT_COUNT) || 80,
    limitWindowHours: parseInt(process.env.WHATSAPP_LIMIT_WINDOW_HOURS) || 6,
  },
  youtube: {
    maxDailyUploads: parseInt(process.env.YOUTUBE_DAILY_UPLOAD_LIMIT) || 100,
  }
};

module.exports = config;