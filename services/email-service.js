const sqlite3 = require('sqlite3');
const { open } = require('sqlite');
const nodemailer = require('nodemailer');
const EmailAccounts = require('./email-accounts');

function isPermanentRecipientError(error) {
  const code = Number(error?.responseCode);
  if (error?.code !== 'EENVELOPE' || !(code >= 500 && code < 600)) {
    return false;
  }
  return !/\b5\.[47]\.\d|limit|quota|relay|too many/i.test(error.response || error.message || '');
}

const HOLD_RETRY_MS = 5 * 60 * 1000;
const URGENT_RETRY_MS = 60 * 1000;

async function classifyFailure(error, transporter) {
  const code = Number(error.responseCode) || 0;
  const answer = String(error.response || error.message || '');
  const isServerLimit = /\b5\.[47]\.\d|limit|quota|relay|too many/i.test(answer);

  if (error.code === 'EAUTH' || (code && error.command === 'MAIL FROM')) return { reason: 'mail_server_refused', shared: true };
  if (isPermanentRecipientError(error) || (error.code === 'EENVELOPE' && !code)) return { reason: 'recipient_refused', needsAction: true };
  if (error.code === 'EMESSAGE' && (!code || code >= 500) && !isServerLimit) return { reason: 'content_refused', needsAction: true };
  if (code) return { reason: 'mail_server_refused' };
  if (!['ECONNECTION', 'ECONNREFUSED', 'ECONNRESET', 'EPIPE', 'ETIMEDOUT', 'ESOCKET', 'EDNS', 'ETLS'].includes(error.code)) {
    return { reason: 'send_error' };
  }

  if (error.message === 'Timeout' || /closed unexpectedly|ECONNRESET|EPIPE/i.test(`${error.message} ${error.code}`)) {
    // The connection broke without an answer. If the server cannot be used at all, the message never got in.
    try {
      await transporter.verify();
      return { reason: 'delivery_uncertain', needsAction: true };
    } catch (verifyError) {
      return { reason: 'mail_server_down', shared: true };
    }
  }
  return { reason: 'mail_server_down', shared: true };
}

class EmailService {
  constructor(redis = null) {
    this.modules = new Map();
    this.configDbPath = process.env.CONFIG_DB_PATH;
    this.logDbPath = process.env.LOG_DB_PATH;
    this.accounts = redis ? new EmailAccounts(redis, this.configDbPath) : null;
  }

  async init(module = 'Global') {
    try {
      const db = await open({
        filename: this.configDbPath,
        driver: sqlite3.Database,
      });
      const targetModule = module || 'Global';

      let serviceConfig = await db.get('SELECT * FROM email_configuration WHERE module = ? LIMIT 1', [targetModule]);

      if (!serviceConfig) {
        console.log(`No service config found for module '${targetModule}', falling back to Global config`);
        serviceConfig = await db.get('SELECT * FROM email_configuration where id = 1 LIMIT 1');
      }

      if (!serviceConfig) {
        throw new Error('Email service configuration not found in database');
      }

      let mainConfig = await db.get('SELECT * FROM email_setting WHERE module = ? AND type = "main" LIMIT 1', [targetModule]);

      if (!mainConfig) {
        console.log(`No main email config found for module '${targetModule}', falling back to Global config`);
        mainConfig = await db.get('SELECT * FROM email_setting WHERE type = "main" LIMIT 1');
      }

      if (!mainConfig) {
        throw new Error('Main email configuration not found in database');
      }

      const now = new Date();
      let mainTransporter = null;
      let backupTransporter = null;
      let backupConfig = null;
      let useBackup = false;
      let mainStatus = 'unknown';

      try {
        mainTransporter = nodemailer.createTransport({
          host: mainConfig.smtp_host,
          port: mainConfig.smtp_port,
          secure: mainConfig.smtp_crypto === 'ssl',
          auth: {
            user: mainConfig.smtp_user,
            pass: mainConfig.smtp_pass,
          },
        });
        console.log(`Main email service for module '${targetModule}' initialized successfully`);
      } catch (mainError) {
        console.error(`Failed to initialize main email service for module '${targetModule}':`, mainError);
        mainTransporter = null;
      }

      // Initialize backup transporter if module has backup enabled (regardless of fail_over setting)
      if (serviceConfig.is_backup_enabled == 1) {
        try {
          backupConfig = await db.get('SELECT * FROM email_setting WHERE module = ? AND type = "backup" LIMIT 1', [targetModule]);
          if (!backupConfig) {
            console.log(`No backup email config found for module '${targetModule}', falling back to Global config`);
            backupConfig = await db.get('SELECT * FROM email_setting WHERE type = "backup" LIMIT 1');
          }

          if (backupConfig) {
            try {
              backupTransporter = nodemailer.createTransport({
                host: backupConfig.smtp_host,
                port: backupConfig.smtp_port,
                secure: backupConfig.smtp_crypto === 'ssl',
                auth: {
                  user: backupConfig.smtp_user,
                  pass: backupConfig.smtp_pass,
                },
              });
              console.log(`Backup email service for module '${targetModule}' initialized successfully`);
            } catch (backupCreateErr) {
              console.error(`Failed to create backup transporter for module '${targetModule}':`, backupCreateErr);
              backupTransporter = null;
            }
          } else {
            console.log(`Backup email configuration not found in database for module '${targetModule}'`);
          }
        } catch (backupError) {
          console.error(`Failed to initialize backup email service for module '${targetModule}':`, backupError);
          backupTransporter = null;
        }
      }

      if (!mainTransporter && backupTransporter && serviceConfig.fail_over == 1) {
        useBackup = true;
        mainStatus = 'down';
      } else if (mainTransporter) {
        mainStatus = 'up';
      } else {
        mainStatus = 'down';
      }

      this.modules.set(targetModule, {
        mainTransporter,
        backupTransporter,
        mainConfig,
        backupConfig,
        serviceConfig,
        useBackup,
        mainStatus,
        lastStatusChangeAt: now,
        lastHealthCheckAt: null,
      });

      await db.close();
      if (!mainTransporter && !backupTransporter) {
        console.warn(`No available email transporter for module '${targetModule}' (main and backup unavailable)`);
        return false;
      }
      return true;
    } catch (error) {
      console.error(`Failed to initialize email service for module '${module || 'Global'}':`, error);
      return false;
    }
  }

  async logEmailAttempt(emailOptions, result, error = null, moduleOverride = null, usedBackup = false) {
    let db;
    let logId = null;
    try {
      db = await open({
        filename: this.logDbPath,
        driver: sqlite3.Database,
      });

      const now = new Date().toISOString();
      const status = error ? 'failed' : 'success';
      const errorMessage = error ? error.message : null;
      const serviceType = usedBackup ? 'backup' : 'main';
      const messageId = result?.messageId || null;
      const module = moduleOverride || emailOptions.module || 'Global';

      const subject = emailOptions.subject || '';
      const recipients = typeof emailOptions.to === 'string'
        ? emailOptions.to
        : Array.isArray(emailOptions.to)
          ? emailOptions.to.join(', ')
          : '';
      const html = emailOptions.html || '';
      const sender = emailOptions.from || '';
      const cc = typeof emailOptions.cc === 'string'
        ? emailOptions.cc
        : Array.isArray(emailOptions.cc)
          ? emailOptions.cc.join(', ')
          : '';

      const inserted = await db.run(
        `INSERT INTO email_log_queue (
            timestamp,
            service_type,
            status,
            subject,
            recipients,
            sender,
            html_body,
            message_id,
            error_message,
            cc,
            module
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        [
          now,
          serviceType,
          status,
          subject,
          recipients,
          sender,
          html,
          messageId,
          errorMessage,
          cc,
          module
        ]
      );

      logId = inserted.lastID;
      await db.close();
      console.log(`Email attempt logged to database: ${status} (module: ${module})`);
    } catch (logError) {
      console.error('Failed to log email attempt to database:', logError);
    } finally {
      if (db) {
        try { await db.close(); } catch (_) {}
      }
    }
    return logId;
  }

  _hold(error, emailOptions, state, { shared = false, ...failure }) {
    const isUrgent = emailOptions.queuePriority === 'high' || Boolean(emailOptions.expiresAt);
    const until = Date.now() + (isUrgent ? URGENT_RETRY_MS : HOLD_RETRY_MS);
    if (state && shared && !isUrgent) {
      state.holdUntil = until;
      state.holdReason = failure.reason;
    }
    error.hold = { ...failure, detail: error.message, until: Math.ceil(until / 1000) };
    return error;
  }

  async _sendWithAccounts(accounts, emailOptions, targetModule, context) {
    const { module, text, queuePriority, expiresAt, from, isRetryEnabled, retryDelay, retryCount, ...mail } = emailOptions;
    mail.html = mail.html || (text ? text.replace(/\n/g, '<br>') : '');

    const { account, info } = await this.accounts.send(accounts, mail, {
      isUrgent: queuePriority === 'high' || Boolean(expiresAt),
      beforeSending: () => (context.markSending ? context.markSending() : undefined),
      log: (used, error, result) => this.logAccountAttempt(mail, result, error, targetModule, used, used !== accounts[0]),
    });

    return { success: true, messageId: info.messageId, response: info.response, usedBackup: account !== accounts[0], module: targetModule, account: account.name };
  }

  async logAccountAttempt(mail, result, error, module, account, isBackup) {
    const from = `"${account.from_name}" <${account.from_email}>`;
    const id = await this.logEmailAttempt({ ...mail, from }, result, error, module, isBackup);
    if (!id) return;

    let db;
    try {
      db = await open({ filename: this.logDbPath, driver: sqlite3.Database });
      await db.run('UPDATE email_log_queue SET account_name = ? WHERE id = ?', [account.name, id]);
    } catch (logError) {
      console.error('Failed to log the e-mail account:', logError.message);
    } finally {
      if (db) await db.close();
    }
  }

  async sendEmail(emailOptions, context = {}) {
    const targetModule = emailOptions.module || 'Global';

    if (emailOptions.expiresAt && Date.now() / 1000 >= emailOptions.expiresAt) {
      await this.logEmailAttempt(emailOptions, null, new Error('Skipped: expired before it could be sent'), targetModule);
      return { success: false, skipped: 'expired' };
    }

    if (this.accounts) {
      let accounts;
      try {
        accounts = await this.accounts.getAccounts(targetModule);
      } catch (error) {
        throw this._hold(error, emailOptions, null, { reason: 'mail_settings_missing' });
      }
      if (accounts.length) return this._sendWithAccounts(accounts, emailOptions, targetModule, context);
    }

    if (!this.modules.has(targetModule)) {
      console.log(`Email module '${targetModule}' not initialized yet, initializing...`);
      await this.init(targetModule);
    }

    if (!this.modules.has(targetModule)) {
      const error = new Error(`Failed to initialize email service for module '${targetModule}'`);
      if (context.heldReason !== 'mail_settings_missing') await this.logEmailAttempt(emailOptions, null, error, targetModule, false);
      throw this._hold(error, emailOptions, null, { reason: 'mail_settings_missing' });
    }

    const state = this.modules.get(targetModule);
    const isUrgent = emailOptions.queuePriority === 'high' || Boolean(emailOptions.expiresAt);
    if (!isUrgent && state.holdUntil > Date.now()) {
      const error = new Error(`E-mail waits: ${state.holdReason}`);
      error.hold = { reason: state.holdReason, until: Math.ceil(state.holdUntil / 1000) };
      throw error;
    }
    if (state.mainStatus === 'down' && state.backupTransporter && state.serviceConfig.fail_over) {
      state.useBackup = true;
    }

    const transporter = state.useBackup ? state.backupTransporter : state.mainTransporter;
    const config = state.useBackup ? state.backupConfig : state.mainConfig;
    let result = null;

    const moduleForLog = targetModule;

    if (!transporter) {
      const error = new Error(`No email service available for module '${moduleForLog}'`);
      if (context.heldReason !== 'mail_settings_missing') this.logEmailAttempt(emailOptions, null, error, moduleForLog, false);
      throw this._hold(error, emailOptions, state, { reason: 'mail_settings_missing' });
    }

    if (context.markSending) {
      try {
        await context.markSending();
      } catch (markError) {
        throw this._hold(markError, emailOptions, state, { reason: 'interrupted' });
      }
    }

    let usedTransporter = null;
    try {
      if (!emailOptions.from) {
        if (!config || !config.from_email || !config.from_name) {
          const cfgErr = new Error(`Sender identity misconfigured for module '${moduleForLog}': missing from_name/from_email`);
          if (!context.heldReason) this.logEmailAttempt(emailOptions, null, cfgErr, moduleForLog, state.useBackup);
          throw cfgErr;
        }
        emailOptions.from = `"${config.from_name}" <${config.from_email}>`;
      }

      if (!emailOptions.html) {
        if (emailOptions.text) {
          emailOptions.html = emailOptions.text.replace(/\n/g, '<br>');
        } else {
          emailOptions.html = '';
        }
      }

      const { module, text, queuePriority, expiresAt, ...emailToSend } = emailOptions;

      try {
        usedTransporter = transporter;
        result = await transporter.sendMail(emailToSend);
        if (!state.useBackup && state.mainStatus !== 'up') {
          state.mainStatus = 'up';
          state.lastStatusChangeAt = new Date();
        }
        this.logEmailAttempt(emailOptions, result, null, moduleForLog, state.useBackup);

        return {
          success: true,
          messageId: result.messageId,
          response: result.response,
          usedBackup: state.useBackup,
          module: moduleForLog
        };
      } catch (sendError) {
        if (!state.useBackup && state.backupTransporter && state.serviceConfig.fail_over) {
          console.log(`Main email service for module '${moduleForLog}' failed, switching to backup`);
          state.useBackup = true;
          state.mainStatus = 'down';
          state.lastStatusChangeAt = new Date();

          if (!context.heldReason) this.logEmailAttempt(emailOptions, null, sendError, moduleForLog, false);

          usedTransporter = state.backupTransporter;
          result = await state.backupTransporter.sendMail(emailToSend);
          this.logEmailAttempt(emailOptions, result, null, moduleForLog, true);

          if (state.serviceConfig.email_notification && state.serviceConfig.admin_email) {
            try {
              const notificationOptions = {
                from: `"${state.backupConfig.from_name}" <${state.backupConfig.from_email}>`,
                to: state.serviceConfig.admin_email,
                subject: `Email Service Failover Activated for ${moduleForLog}`,
                html: `<p>The main email service for module '${moduleForLog}' failed and the system has switched to the backup service.</p><p>Error: ${sendError.message}</p>`
              };

              const notifyResult = await state.backupTransporter.sendMail(notificationOptions);
              this.logEmailAttempt(notificationOptions, notifyResult, null, moduleForLog, true);
              console.log(`Failover notification sent to admin for module '${moduleForLog}'`);
            } catch (notifyError) {
              console.error(`Failed to send failover notification for module '${moduleForLog}':`, notifyError);
            }
          }

          return {
            success: true,
            messageId: result.messageId,
            response: result.response,
            usedBackup: true,
            module: moduleForLog
          };
        }

        if (!context.heldReason) this.logEmailAttempt(emailOptions, null, sendError, moduleForLog, state.useBackup);
        throw sendError;
      }
    } catch (error) {
      const failure = usedTransporter ? await classifyFailure(error, usedTransporter) : { reason: 'mail_settings_missing' };
      if (!failure.needsAction && state.useBackup && state.mainTransporter) {
        state.useBackup = false;
        state.mainStatus = 'unknown';
      }
      this._hold(error, emailOptions, state, failure);
      console.error(`Failed to send email for module '${moduleForLog}':`, error);
      if (!result && failure.reason !== context.heldReason) {
        this.logEmailAttempt(emailOptions, null, error, moduleForLog, false);
      }
      throw error;
    }
  }

  async checkServiceHealth() {
    let anyRecovered = false;
    const checkTime = new Date();
    for (const [mod, state] of this.modules.entries()) {
      state.lastHealthCheckAt = checkTime;
      if (state.useBackup && state.mainTransporter) {
        try {
          await state.mainTransporter.verify();
          console.log(`Main email service for module '${mod}' has recovered, switching back`);
          state.useBackup = false;
          state.mainStatus = 'up';
          state.lastStatusChangeAt = checkTime;

          if (state.serviceConfig.email_notification && state.serviceConfig.admin_email && state.backupTransporter) {
            try {
              const notificationOptions = {
                from: `"${state.backupConfig.from_name}" <${state.backupConfig.from_email}>`,
                to: state.serviceConfig.admin_email,
                subject: `Email Service Recovery for ${mod}`,
                html: `<p>The main email service for module '${mod}' has recovered and is now being used again.</p>`
              };

              const result = await state.backupTransporter.sendMail(notificationOptions);
              this.logEmailAttempt(notificationOptions, result, null, mod, true);
              console.log(`Recovery notification sent to admin for module '${mod}'`);
            } catch (notifyError) {
              console.error(`Failed to send recovery notification for module '${mod}':`, notifyError);
            }
          }

          anyRecovered = true;
        } catch (error) {
          state.mainStatus = 'down';
          console.log(`Main email service for module '${mod}' is still unavailable`);
        }
      }
    }
    return anyRecovered || this.hasAnyBackupActive() === false;
  }

  hasAnyBackupActive() {
    for (const state of this.modules.values()) {
      if (state.useBackup) return true;
    }
    return false;
  }
}

module.exports = EmailService;
