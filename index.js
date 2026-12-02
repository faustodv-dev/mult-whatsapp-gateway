import makeWASocket, {
  useMultiFileAuthState,
  DisconnectReason,
  fetchLatestBaileysVersion,
  Browsers,
  makeCacheableSignalKeyStore,
  downloadMediaMessage
} from '@whiskeysockets/baileys';
// namespace só para detectar funções que dependem da versão instalada do Baileys (um import nomeado inexistente derrubaria o processo)
import * as BaileysNs from '@whiskeysockets/baileys';
import express from 'express';
import cors from 'cors';
import QRCode from 'qrcode';
import pino from 'pino';
import fs from 'fs';
import path from 'path';
import crypto from 'crypto';

const app = express();
app.use(cors());
app.use(express.json({ limit: '15mb' }));

const PORT = process.env.PORT || 3000;
const API_KEY = (process.env.API_KEY || 'multZap2026!secret').trim();

const cleanUrl = (url) => String(url || '').replace(/\[.*?\]\((.*?)\)/g, '$1').replace(/\/+$/, '').trim();
const WEBHOOK_URL = cleanUrl(process.env.WEBHOOK_URL || 'https://multmanager.vercel.app/api/whatsapp-webhook');
const FOLLOWUP_CRON_URL = WEBHOOK_URL.replace('/api/whatsapp-webhook', '/api/ai-followup');
const SUPABASE_URL = cleanUrl(process.env.SUPABASE_URL || 'https://mpzupaofcmuaiiitgzud.supabase.co');
const SUPABASE_KEY = (process.env.SUPABASE_KEY || process.env.SUPABASE_SERVICE_ROLE_KEY || '').replace(/[\r\n\s]+/g, '');

// ── v10: configurações OPCIONAIS (se não definidas no Render, nada muda) ─────────────────────────
const WEBHOOK_SHARED_SECRET = String(process.env.WEBHOOK_SHARED_SECRET || '').trim(); // mesmo valor da Vercel
const ADMIN_KEY = String(process.env.ADMIN_KEY || '').trim(); // protege painel/QR/logout/status (opcional)
const FUP_CRON_INTERVAL_MIN = Math.max(2, Number(process.env.FUP_CRON_INTERVAL_MIN) || 10);
const FUP_CRON_LIMIT = Math.min(20, Math.max(1, Number(process.env.FUP_CRON_LIMIT) || 3));
const BACKUP_INTERVAL_MIN = Math.max(5, Number(process.env.BACKUP_INTERVAL_MIN) || 60);
const MAX_SEND_QUEUE_PER_UNIT = Math.max(20, Number(process.env.MAX_SEND_QUEUE_PER_UNIT) || 300);
const BOOT_CLOUD_RESTORE_DELAY_MS =
  process.env.BOOT_CLOUD_RESTORE_DELAY_MS !== undefined && process.env.BOOT_CLOUD_RESTORE_DELAY_MS !== ''
    ? Math.max(0, Number(process.env.BOOT_CLOUD_RESTORE_DELAY_MS) || 0)
    : 20000;
const startedAtMs = Date.now();

if (API_KEY === 'multZap2026!secret') {
  console.warn('[seguranca] API_KEY está usando o valor padrão legado. Defina API_KEY no Render (e a mesma GATEWAY_KEY na Vercel) quando puder.');
}

const sessions = {};
const sendQueues = {};
const backupTimers = {};
const lastBackupTimestamp = {};
const pendingRetryTimers = new Map();

const sentProtoMessagesCache = new Map();
const recentAiTexts = new Set();
const processedMsgIds = new Set();
const lidToPhoneMap = new Map();
const phoneToLidMap = new Map();
const humanActiveContacts = new Map();
const msgRetryCounterMap = new Map();

let cachedUnits = [];
const recentEvents = [];
let lastBackupResult = 'none';
let lastAutoFupTriggerResult = 'waiting_first_tick';
let shuttingDown = false;
let activeSends = 0;
let fupCronInFlight = false;
const backupInFlight = {};
// v10.1: economia de banda do Render (plano free): só envia backup quando o conteúdo mudou
const lastBackupHash = {};
const lastBackupOkAt = {};
const BACKUP_MAX_SESSIONS = Math.max(60, Number(process.env.BACKUP_MAX_SESSIONS) || 400);  // v14: era 60
const BACKUP_MAX_PREKEYS = Math.max(50, Number(process.env.BACKUP_MAX_PREKEYS) || 1500);   // v14.1: o Baileys gera ~812 de uma vez; 300 deixava mais da metade de fora
const lastBackupComposition = {};
const lastRestoreComposition = {};
const BACKUP_FORCE_REFRESH_MS = 6 * 60 * 60 * 1000; // mesmo sem mudança, reenvia a cada 6 h (garante que a nuvem tem uma cópia)
const netStats = { backupBytes: 0, backupCount: 0, backupSkippedUnchanged: 0, webhookBytes: 0, webhookCount: 0 };
const pendingSendCount = {};
const sendResults = new Map();

// Nível de log do Baileys: antes 'silent' (ficávamos cegos). 'error' mostra só falhas reais (ex.: falha ao decifrar mensagem)
// e NÃO imprime o conteúdo das chaves/sessões Signal (isso só aparece em 'info'/'debug'). Pode ser ajustado por env LOG_LEVEL.
// Teste opt-in (padrão DESLIGADO): pede ao Baileys para ignorar os stories (status@broadcast) dos contatos. Hipótese: o WhatsApp derruba a
// sessão a cada ~50 min por causa de um ack de status/mídia. Para testar: IGNORE_STATUS_BROADCAST=true no Render e acompanhar /status.
// v12: padrão agora é ignorar stories (status@broadcast). Para voltar ao antigo: IGNORE_STATUS_BROADCAST=false no Render.
const IGNORE_STATUS_BROADCAST = String(process.env.IGNORE_STATUS_BROADCAST || 'true').toLowerCase() === 'true';
// v12: o celular reenviava sem parar o mesmo aviso de histórico com um arquivo já expirado (download 403).
// Cada reenvio fazia o Baileys tentar de novo e a memória do plano free (512 MB) estourava. Depois de
// HISTORY_NOTIF_MAX_TRIES tentativas do mesmo arquivo, o gateway recusa o histórico e o loop para.
const HISTORY_NOTIF_MAX_TRIES = Math.max(1, Number(process.env.HISTORY_NOTIF_MAX_TRIES) || 2);
const historyNotifSeen = new Map(); // chave: caminho do arquivo de histórico -> quantas vezes chegou
function allowHistorySync(unitId, msg) {
  const sType = msg?.syncType;
  // 2 = FULL (histórico completo), 6 = ON_DEMAND: pesados e desnecessários para o CRM
  if (sType === 2 || sType === 6) return false;
  const key = `${unitId}:${msg?.directPath || msg?.fileSha256?.toString?.('base64') || 'sem_chave'}`;
  const n = (historyNotifSeen.get(key) || 0) + 1;
  historyNotifSeen.set(key, n);
  if (historyNotifSeen.size > 500) historyNotifSeen.delete(historyNotifSeen.keys().next().value);
  if (n > HISTORY_NOTIF_MAX_TRIES) {
    if (n === HISTORY_NOTIF_MAX_TRIES + 1) console.warn(`[HISTORY_SYNC] unidade ${unitId}: mesmo aviso de histórico repetido ${n}x, ignorando (syncType=${sType})`);
    return false;
  }
  return true;
}
const LOG_LEVEL = ['silent', 'fatal', 'error', 'warn'].includes(String(process.env.LOG_LEVEL || '').trim()) ? String(process.env.LOG_LEVEL).trim() : 'error';
const logger = pino({ level: LOG_LEVEL });
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const randomBetween = (min, max) => Math.floor(Math.random() * (max - min + 1)) + min;

// ── v10: helpers de segurança (comparação em tempo constante, HTML seguro, cookie admin) ─────────
function safeEqual(a, b) {
  try {
    const ha = crypto.createHash('sha256').update(String(a ?? '')).digest();
    const hb = crypto.createHash('sha256').update(String(b ?? '')).digest();
    return crypto.timingSafeEqual(ha, hb);
  } catch {
    return false;
  }
}

function escapeHtml(v) {
  return String(v ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
}

function readCookie(req, name) {
  const raw = String(req.headers?.cookie || '');
  for (const part of raw.split(';')) {
    const idx = part.indexOf('=');
    if (idx < 0) continue;
    if (part.slice(0, idx).trim() === name) {
      try { return decodeURIComponent(part.slice(idx + 1).trim()); } catch { return ''; }
    }
  }
  return '';
}

function secretHeaders() {
  return WEBHOOK_SHARED_SECRET
    ? { 'x-webhook-secret': WEBHOOK_SHARED_SECRET, Authorization: `Bearer ${WEBHOOK_SHARED_SECRET}` }
    : {};
}

// Sem ADMIN_KEY definido => tudo liberado (comportamento anterior). Com ADMIN_KEY => exige chave.
function isAdminAuthorized(req, res = null) {
  if (!ADMIN_KEY) return true;
  const apiHeader = req.headers['apikey'];
  if (apiHeader && safeEqual(apiHeader, API_KEY)) return true;
  const fromHeader = req.headers['x-admin-key'];
  if (fromHeader && safeEqual(fromHeader, ADMIN_KEY)) return true;
  const fromQuery = req.query?.key;
  if (fromQuery && safeEqual(fromQuery, ADMIN_KEY)) {
    if (res) {
      const secure = String(req.headers['x-forwarded-proto'] || '').includes('https') ? '; Secure' : '';
      res.setHeader('Set-Cookie', `mult_admin=${encodeURIComponent(ADMIN_KEY)}; HttpOnly; Path=/; Max-Age=2592000; SameSite=Lax${secure}`);
    }
    return true;
  }
  const fromCookie = readCookie(req, 'mult_admin');
  if (fromCookie && safeEqual(fromCookie, ADMIN_KEY)) return true;
  return false;
}

function adminGate(req, res) {
  if (isAdminAuthorized(req, res)) return true;
  res.status(401).send('Acesso restrito. Abra esta página uma vez com ?key=SUA_ADMIN_KEY.');
  return false;
}

const msgRetryCounterCache = {
  get: (key) => msgRetryCounterMap.get(key),
  set: (key, value) => {
    msgRetryCounterMap.set(key, value);
    if (msgRetryCounterMap.size > 1500) {
      const firstKey = msgRetryCounterMap.keys().next().value;
      msgRetryCounterMap.delete(firstKey);
    }
  },
  del: (key) => msgRetryCounterMap.delete(key),
  flushAll: () => msgRetryCounterMap.clear()
};

function setBoundedMap(map, key, value, maxSize = 1500) {
  map.set(key, value);
  if (map.size > maxSize) {
    const firstKey = map.keys().next().value;
    map.delete(firstKey);
  }
}

function addBoundedSet(set, value, maxSize = 1500) {
  set.add(value);
  if (set.size > maxSize) {
    const firstVal = set.values().next().value;
    set.delete(firstVal);
  }
}

function logEvent(info) {
  recentEvents.unshift({ time: new Date().toISOString(), ...info });
  if (recentEvents.length > 100) recentEvents.pop();
}


// ==== LATE_MSG_START
// Mensagens de CLIENTE que o WhatsApp entrega atrasadas (backlog ao reconectar). Antes: qualquer mensagem com mais de 60 s era
// descartada em silêncio, então o lead nunca era criado e a boas-vindas nunca saía. Agora, mensagens de cliente (fromMe=false) do tipo
// 'notify' ou 'append' (o Baileys entrega o backlog offline como 'append') com até LATE_MSG_MAX_AGE_MIN minutos (padrão 24 h) são processadas. A duplicidade é evitada por processedMsgIds
// (id da mensagem). Mensagens enviadas por nós/celular continuam com a regra antiga (só marcam "atendimento humano").
// Desliga tudo com LATE_MSG_PROCESS=false.
const LATE_MSG_PROCESS = String(process.env.LATE_MSG_PROCESS || 'true').toLowerCase() !== 'false';
const LATE_MSG_MAX_AGE_S = Math.max(120, Number(process.env.LATE_MSG_MAX_AGE_MIN) || 1440) * 60;
const LATE_MSG_MAX_PER_BATCH = Math.max(1, Number(process.env.LATE_MSG_MAX_PER_BATCH) || 30);
const FRESH_MSG_MAX_AGE_S = 60; // regra original: mensagem "fresca"

// Função pura (testável). Devolve 'fresh' (processa como sempre), 'late' (processa atrasada) ou 'skip' (descarta como antes).
function classifyIncomingAge({ batchType, fromMe, ageS, lateInBatch = 0 }, cfg = {}) {
  const fresh = cfg.freshMaxAgeS ?? FRESH_MSG_MAX_AGE_S;
  const enabled = cfg.enabled ?? LATE_MSG_PROCESS;
  const maxAge = cfg.maxAgeS ?? LATE_MSG_MAX_AGE_S;
  const maxBatch = cfg.maxPerBatch ?? LATE_MSG_MAX_PER_BATCH;
  if (!Number.isFinite(ageS) || ageS <= fresh) return 'fresh';
  if (!enabled || fromMe || (batchType !== 'notify' && batchType !== 'append')) return 'skip';
  if (ageS > maxAge) return 'skip';
  if (lateInBatch >= maxBatch) return 'skip';
  return 'late';
}

function maskJid(jid) {
  const digits = String(jid || '').split('@')[0].replace(/\D/g, '');
  return digits ? `***${digits.slice(-4)}` : 'vazio';
}
// ==== LATE_MSG_END

// ==== SESSION_HEALTH_START
// Saúde de recebimento por unidade: contadores simples em memória (sem leitura/escrita no banco) + vigia de silêncio.
// "Surda" = conectada e enviando, mas sem receber mensagens (Baileys #2491). O vigia só reinicia o socket (mesmo que um deploy faz);
// quando a causa é chave desincronizada, só refazer o pareamento (QR) resolve — por isso o estado também aparece em /status.
const SILENCE_RESTART_MIN = Math.max(30, Number(process.env.SILENCE_RESTART_MIN) || 120);     // minutos sem receber nada (horário comercial)
const SILENCE_COOLDOWN_MIN = Math.max(60, Number(process.env.SILENCE_COOLDOWN_MIN) || 180); // no máx. 1 reinício por unidade nesse intervalo
const SILENCE_AUTO_RESTART = String(process.env.SILENCE_AUTO_RESTART || 'true').toLowerCase() !== 'false';
const SILENCE_BUSINESS_HOURS = { from: 8, to: 21 }; // horário de Brasília

function newHealth() {
  return {
    connectedAt: null,
    upsertBatches: 0,
    inboundMsgs: 0,       // mensagens de clientes (fromMe=false) vistas em messages.upsert
    outboundSeen: 0,      // mensagens enviadas por nós/celular vistas em messages.upsert
    undecryptable: 0,     // chegou o envelope, mas sem conteúdo (falha ao decifrar)
    skippedOld: 0,        // descartadas por serem mais antigas que 60 s (regra existente)
    lastAnyAt: null,
    lastInboundAt: null,
    lastDirectInboundAt: null, // v12: última mensagem de cliente em conversa 1:1 (sem stories, grupos ou canais)
    lastUndecryptableAt: null,
    lastSkippedOldAgeS: null,
    lateProcessed: 0,         // mensagens de cliente atrasadas que agora são processadas
    lastLateAgeS: null,
    lastLateAt: null,
    statusBroadcastSeen: 0,   // status@broadcast (stories dos contatos) recebidos: investigação das quedas a cada 50 min
    lastStatusBroadcastAt: null,
    lastClose: null,          // { at, status_code, reason, ack_class, ack_type, uptime_min }
    lastSilenceRestartAt: null,
    silenceRestarts: 0
  };
}

function isBusinessHoursBR(now = new Date()) {
  try {
    const h = Number(new Intl.DateTimeFormat('en-GB', { hour: '2-digit', hour12: false, timeZone: 'America/Sao_Paulo' }).format(now));
    return h >= SILENCE_BUSINESS_HOURS.from && h < SILENCE_BUSINESS_HOURS.to;
  } catch { return true; }
}

// Decide se a sessão parece surda. Função pura (testável): recebe o estado e o "agora".
function evaluateSilence(health, status, nowMs, opts = {}) {
  const thresholdMs = (opts.silenceMin ?? SILENCE_RESTART_MIN) * 60 * 1000;
  const cooldownMs = (opts.cooldownMin ?? SILENCE_COOLDOWN_MIN) * 60 * 1000;
  if (!health || status !== 'connected') return { suspect: false, restart: false, reason: 'nao_conectada' };
  if (!health.connectedAt) return { suspect: false, restart: false, reason: 'sem_horario_de_conexao' };
  // v12: stories e grupos continuavam chegando numa sessão que já não recebia conversas 1:1,
  // então o relógio do watchdog nunca zerava. Agora só conta mensagem de cliente em conversa 1:1.
  const refMs = Math.max(health.connectedAt, health.lastDirectInboundAt || 0);
  const silentMs = nowMs - refMs;
  const suspect = silentMs >= thresholdMs;
  const business = opts.business ?? isBusinessHoursBR(new Date(nowMs));
  const cooled = !health.lastSilenceRestartAt || nowMs - health.lastSilenceRestartAt >= cooldownMs;
  return { suspect, restart: suspect && business && cooled, silentMin: Math.round(silentMs / 60000), reason: suspect ? (business ? (cooled ? 'silencio_prolongado' : 'em_cooldown') : 'fora_do_horario') : 'ok' };
}

function healthSummary(s) {
  const h = s.health;
  if (!h) return null;
  const nowMs = Date.now();
  const ev = evaluateSilence(h, s.status, nowMs);
  const iso = (ms) => (ms ? new Date(ms).toISOString() : null);
  return {
    connected_since: iso(h.connectedAt),
    upsert_batches: h.upsertBatches,
    inbound_msgs: h.inboundMsgs,
    outbound_seen: h.outboundSeen,
    undecryptable: h.undecryptable,
    skipped_old: h.skippedOld,
    last_skipped_old_age_s: h.lastSkippedOldAgeS,
    late_processed: h.lateProcessed,
    last_late_age_s: h.lastLateAgeS,
    last_late_at: iso(h.lastLateAt),
    status_broadcast_seen: h.statusBroadcastSeen,
    last_status_broadcast_at: iso(h.lastStatusBroadcastAt),
    last_close: h.lastClose,
    last_any_event_at: iso(h.lastAnyAt),
    last_inbound_at: iso(h.lastInboundAt),
    last_direct_inbound_at: iso(h.lastDirectInboundAt),
    last_undecryptable_at: iso(h.lastUndecryptableAt),
    silent_for_min: ev.silentMin ?? null,
    suspect_deaf: ev.suspect,
    silence_restarts: h.silenceRestarts,
    last_silence_restart_at: iso(h.lastSilenceRestartAt)
  };
}

let baileysInstalledVersion = null;
try {
  baileysInstalledVersion = JSON.parse(fs.readFileSync(path.join(process.cwd(), 'node_modules/@whiskeysockets/baileys/package.json'), 'utf8')).version || null;
} catch {}
// ==== SESSION_HEALTH_END

// ==== DEAF_ALERT_START
// Alerta de unidade surda (v14): avisa por WhatsApp quando uma unidade conectada fica muito tempo sem receber mensagem de cliente.
// Só AVISA (quem reinicia o socket continua sendo o vigia acima). Não escreve no banco e não cria lead no CRM.
// ALERT_WHATSAPP: número que recebe o aviso (padrão abaixo; "off" desliga). DEAF_ALERT_MIN: minutos sem receber (padrão 120).
const DEAF_ALERT_RAW = process.env.ALERT_WHATSAPP === undefined ? '5564992188566' : String(process.env.ALERT_WHATSAPP).trim();
const DEAF_ALERT_TO = (() => {
  const d = DEAF_ALERT_RAW.replace(/\D/g, '');
  if (d.length < 10) return null; // vazio, "off", "false"...
  return d.startsWith('55') ? d : `55${d}`;
})();
const DEAF_ALERT_MIN = Math.max(30, Number(process.env.DEAF_ALERT_MIN) || 120);
const DEAF_ALERT_REPEAT_MIN = Math.max(60, Number(process.env.DEAF_ALERT_REPEAT_MIN) || 120); // lembrete se continuar surda
const DEAF_ALERT_MAX = Math.max(1, Number(process.env.DEAF_ALERT_MAX) || 3);                    // no máx. avisos por episódio
const DEAF_ALERT_HOURS = { from: 8, to: 20 };                                                    // horário de Brasília
const DEAF_ALERT_SUNDAY = String(process.env.DEAF_ALERT_SUNDAY || 'false').toLowerCase() === 'true';
const deafAlertState = {};   // por unidade: { open, openedAt, lastAlertAt, count }
const deafAlertRetryAt = {}; // por unidade: não tentar de novo antes disso se o envio falhar
const deafAlertLast = { at: null, unit: null, kind: null, ok: null, sender: null, error: null };

function brClockParts(now) {
  try {
    const parts = new Intl.DateTimeFormat('en-US', { timeZone: 'America/Sao_Paulo', hourCycle: 'h23', weekday: 'short', hour: '2-digit', minute: '2-digit', second: '2-digit' }).formatToParts(now);
    const g = (t) => parts.find((p) => p.type === t)?.value;
    return { h: Number(g('hour')), m: Number(g('minute')), s: Number(g('second')), wd: g('weekday') };
  } catch { return null; }
}

function hhmmBR(ms) {
  try { return new Intl.DateTimeFormat('pt-BR', { timeZone: 'America/Sao_Paulo', hour: '2-digit', minute: '2-digit', hour12: false }).format(new Date(ms)); } catch { return ''; }
}

function fmtMinutes(min) {
  const m = Math.max(0, Math.round(min));
  if (m < 60) return `${m} min`;
  const h = Math.floor(m / 60), r = m % 60;
  return r ? `${h} h ${r} min` : `${h} h`;
}

// Decide se deve avisar. Função pura (testável). Devolve { action: 'alert'|'recovered'|null, state, silentMin, reason }.
// O silêncio só conta DENTRO do horário de aviso (senão toda manhã, às 8h, as unidades pareceriam surdas por causa da noite).
function evaluateDeafAlert(state, health, status, nowMs, cfg = {}) {
  const c = { min: DEAF_ALERT_MIN, repeatMin: DEAF_ALERT_REPEAT_MIN, max: DEAF_ALERT_MAX, hours: DEAF_ALERT_HOURS, sunday: DEAF_ALERT_SUNDAY, ...cfg };
  const st = state || { open: false, openedAt: null, lastAlertAt: null, count: 0 };
  if (!health || status !== 'connected' || !health.connectedAt) return { action: null, state: st, silentMin: null, reason: 'nao_conectada' };
  const clock = cfg.clock !== undefined ? cfg.clock : brClockParts(new Date(nowMs));
  const inWindow = clock ? (clock.h >= c.hours.from && clock.h < c.hours.to && (c.sunday || clock.wd !== 'Sun')) : true;
  const refMs = Math.max(health.connectedAt, health.lastDirectInboundAt || 0);
  let silentMs = nowMs - refMs;
  if (clock && inWindow) {
    const sinceOpenMs = ((clock.h - c.hours.from) * 3600 + clock.m * 60 + clock.s) * 1000;
    silentMs = Math.min(silentMs, sinceOpenMs);
  }
  const silentMin = Math.round(silentMs / 60000);
  if (st.open && health.lastDirectInboundAt && health.lastDirectInboundAt > st.openedAt) {
    if (!inWindow) return { action: null, state: st, silentMin, reason: 'aguardando_horario' };
    return { action: 'recovered', state: { open: false, openedAt: null, lastAlertAt: null, count: 0 }, silentMin, reason: 'voltou' };
  }
  if (!inWindow) return { action: null, state: st, silentMin, reason: 'fora_do_horario' };
  if (silentMin < c.min) return { action: null, state: st, silentMin, reason: 'ok' };
  if (!st.open) return { action: 'alert', state: { open: true, openedAt: nowMs, lastAlertAt: nowMs, count: 1 }, silentMin, reason: 'silencio_prolongado' };
  if (st.count < c.max && nowMs - st.lastAlertAt >= c.repeatMin * 60000) {
    return { action: 'alert', state: { ...st, lastAlertAt: nowMs, count: st.count + 1 }, silentMin, reason: 'lembrete' };
  }
  return { action: null, state: st, silentMin, reason: st.count >= c.max ? 'limite_de_avisos' : 'aviso_recente' };
}

// Escolhe quem envia: outra unidade saudável > outra unidade com aviso aberto > a própria unidade surda. Nunca a que seria o destino.
function pickAlertSender(sessionsMap, deafUnitId, toDigits, stateMap = {}) {
  const dest = new Set(getPhoneVariants(toDigits));
  let best = null;
  for (const [id, s] of Object.entries(sessionsMap || {})) {
    if (!s || s.status !== 'connected' || !s.sock) continue;
    if (getPhoneVariants(s.phone || '').some((v) => dest.has(v))) continue;
    const rank = id === deafUnitId ? 2 : (stateMap[id]?.open ? 1 : 0);
    if (!best || rank < best.rank) best = { id, rank };
  }
  return best ? best.id : null;
}

function buildDeafAlertText(kind, unitName, info = {}) {
  if (kind === 'recovered') {
    return `✅ MULT — ${unitName}: voltou a receber mensagens de clientes (última às ${hhmmBR(info.lastInboundAt)}).`;
  }
  if (kind === 'test') {
    return '🧪 MULT: teste do aviso de unidade surda. Se você recebeu esta mensagem, o aviso está funcionando.';
  }
  const lembrete = info.count > 1 ? ` (lembrete ${info.count}/${info.max})` : '';
  return `⚠️ MULT — ${unitName}${lembrete}: sem receber mensagem de cliente há ${fmtMinutes(info.silentMin)} (agora são ${hhmmBR(info.now)}).\n\n` +
    `Pode ser só falta de movimento. Mas se a equipe está vendo mensagens chegar no celular e elas não aparecem no CRM, a unidade ficou "surda".\n\n` +
    (info.autoRestart ? 'O sistema tenta reiniciar a conexão sozinho (no máximo 1 vez a cada 3 horas). ' : '') +
    'Se continuar assim, abra a página da unidade, desconecte o WhatsApp no celular e leia o QR de novo.';
}

async function sendDeafAlertWhatsApp(senderUnitId, text) {
  const s = sessions[senderUnitId];
  if (!s || s.status !== 'connected' || !s.sock) throw new Error('remetente_indisponivel');
  const sock = s.sock;
  let jid = `${DEAF_ALERT_TO}@s.whatsapp.net`;
  for (const num of getPhoneVariants(DEAF_ALERT_TO)) {
    try {
      const r = await Promise.race([sock.onWhatsApp(num), new Promise((_, rej) => setTimeout(() => rej(new Error('timeout')), 8000))]);
      const first = Array.isArray(r) ? r[0] : null;
      if (first && first.exists && first.jid) { jid = first.jid; break; }
    } catch {}
  }
  // evita que o "eco" da mensagem enviada seja tratado como conversa de cliente (o gateway ignora textos que ele mesmo enviou)
  const key = String(text).trim().slice(0, 50);
  addBoundedSet(recentAiTexts, key, 500);
  setTimeout(() => recentAiTexts.delete(key), 120000);
  const sent = await sock.sendMessage(jid, { text });
  if (sent?.key?.id) addBoundedSet(processedMsgIds, sent.key.id, 1000);
  return { jid, msgId: sent?.key?.id || null };
}

async function deliverDeafAlert(kind, unitId, unitName, text) {
  const senderId = pickAlertSender(sessions, unitId, DEAF_ALERT_TO, deafAlertState);
  deafAlertLast.at = new Date().toISOString(); deafAlertLast.unit = unitName; deafAlertLast.kind = kind; deafAlertLast.sender = senderId ? (sessions[senderId]?.name || senderId) : null;
  if (!senderId) {
    deafAlertLast.ok = false; deafAlertLast.error = 'sem_remetente_conectado';
    logEvent({ status: 'deaf_alert_no_sender', unitId, unitName, kind });
    return false;
  }
  let ok = false;
  await enqueueUnitSend(senderId, async () => {
    try {
      await sendDeafAlertWhatsApp(senderId, text);
      ok = true;
    } catch (err) {
      deafAlertLast.error = String(err?.message || err).slice(0, 160);
    }
  });
  deafAlertLast.ok = ok;
  if (ok) deafAlertLast.error = null;
  logEvent({ status: ok ? 'deaf_alert_sent' : 'deaf_alert_failed', unitId, unitName, kind, sender: sessions[senderId]?.name || senderId, error: ok ? undefined : deafAlertLast.error });
  return ok;
}

// Chamado pelo vigia (a cada ~2 min) para cada unidade conectada. Não bloqueia o vigia.
async function deafAlertTick(unitId, s, nowMs) {
  if (!DEAF_ALERT_TO || !s || !s.health) return;
  if (deafAlertRetryAt[unitId] && nowMs < deafAlertRetryAt[unitId]) return;
  const prev = deafAlertState[unitId];
  const r = evaluateDeafAlert(prev, s.health, s.status, nowMs);
  if (!r.action) return;
  deafAlertState[unitId] = r.state; // marca antes de enviar: nunca avisa duas vezes pelo mesmo motivo
  const text = r.action === 'recovered'
    ? buildDeafAlertText('recovered', s.name, { lastInboundAt: s.health.lastDirectInboundAt })
    : buildDeafAlertText('alert', s.name, { silentMin: r.silentMin, now: nowMs, count: r.state.count, max: DEAF_ALERT_MAX, autoRestart: SILENCE_AUTO_RESTART });
  const ok = await deliverDeafAlert(r.action, unitId, s.name, text);
  if (!ok) {
    deafAlertState[unitId] = prev; // não conseguiu avisar: tenta de novo mais tarde
    deafAlertRetryAt[unitId] = nowMs + 10 * 60 * 1000;
  }
}

function deafAlertStatus() {
  return {
    enabled: Boolean(DEAF_ALERT_TO),
    to: DEAF_ALERT_TO ? `***${DEAF_ALERT_TO.slice(-4)}` : null,
    min: DEAF_ALERT_MIN,
    repeat_min: DEAF_ALERT_REPEAT_MIN,
    max_per_episode: DEAF_ALERT_MAX,
    hours_br: DEAF_ALERT_HOURS,
    sunday: DEAF_ALERT_SUNDAY,
    last: deafAlertLast,
    units: deafAlertState
  };
}
// ==== DEAF_ALERT_END


// ==== WA_VERSION_START
// Versão do WhatsApp Web usada na conexão. Desde ~30/11/2026 o WhatsApp recusa versões antigas, e
// fetchLatestBaileysVersion() só lê uma constante do repositório do Baileys (pode devolver uma versão já recusada).
// fetchLatestWaWebVersion() consulta a versão atual do WhatsApp Web.
// v13 (blindagem): se a consulta falhar (ex.: 429 "Too Many Requests"), NUNCA cai numa versão velha:
//   1) usa a última versão boa obtida do WhatsApp Web (guardada em memória);
//   2) senão, usa o PISO fixo (versão confirmada como aceita) ou a constante do Baileys, a que for MAIS NOVA;
// e, ao tomar 429, para de consultar por 30 min (antes: tentava de novo a cada 60 s e agravava o bloqueio).
const WA_VERSION_PISO = [2, 3000, 1056918234]; // versão aceita e recebendo mensagens em 02/12/2026; atualizar de vez em quando
let lastWaVersion = null;   // { version, source, at, web_backoff_ate, ultima_web_boa } — aparece em /status
let waVersionCache = null;  // { version, source, until }
let ultimaWebBoa = null;    // última versão vinda do WhatsApp Web
let waWeb429Ate = 0;        // enquanto Date.now() < isto, nem tenta a web (pausa anti rate-limit)
let lastWaVersionLogKey = '';

// Devolve a maior das duas versões ([a,b,c]); ignora a que for nula.
function waVersionMaisNova(a, b) {
  if (!a) return b;
  if (!b) return a;
  for (let i = 0; i < 3; i++) {
    const x = Number(a[i] || 0);
    const y = Number(b[i] || 0);
    if (x !== y) return x > y ? a : b;
  }
  return a;
}

async function resolveWaVersion() {
  const nowMs = Date.now();
  if (waVersionCache && waVersionCache.until > nowMs) return waVersionCache;

  const withTimeout = (promise, ms) =>
    Promise.race([promise, new Promise((_, reject) => setTimeout(() => reject(new Error('timeout')), ms))]);
  const valid = (v) => Array.isArray(v) && v.length === 3 && v.every((n) => Number.isFinite(Number(n)));

  let out = null;
  let webError = null;
  if (typeof BaileysNs.fetchLatestWaWebVersion !== 'function') {
    webError = 'funcao_indisponivel_nesta_versao_do_baileys';
  } else if (nowMs < waWeb429Ate) {
    webError = 'em_pausa_por_limite_de_consultas';
  } else {
    try {
      const r = await withTimeout(BaileysNs.fetchLatestWaWebVersion({}), 10000);
      if (r && valid(r.version) && r.isLatest !== false && !r.error) {
        ultimaWebBoa = r.version.map(Number);
        out = { version: ultimaWebBoa, source: 'whatsapp_web', ttl: 30 * 60 * 1000 };
      } else {
        webError = r && r.error ? String(r.error.message || r.error).slice(0, 160) : 'resposta_sem_versao_atual';
      }
    } catch (e) {
      webError = String(e && e.message ? e.message : e).slice(0, 160);
    }
    if (!out && webError && /429|too many requests/i.test(webError)) waWeb429Ate = nowMs + 30 * 60 * 1000;
  }

  let constError = null;
  if (!out && ultimaWebBoa) {
    out = { version: ultimaWebBoa, source: 'ultima_web_boa', ttl: 15 * 60 * 1000 };
  }
  if (!out) {
    let base = [...WA_VERSION_PISO];
    let src = 'piso_fixo';
    try {
      const r = await withTimeout(fetchLatestBaileysVersion(), 10000);
      if (r && valid(r.version)) {
        const c = r.version.map(Number);
        if (waVersionMaisNova(c, base) === c) { base = c; src = 'baileys_constante'; }
      }
    } catch (e) {
      constError = String(e && e.message ? e.message : e).slice(0, 160);
    }
    out = { version: base, source: src, ttl: 15 * 60 * 1000 };
  }

  waVersionCache = { ...out, until: nowMs + out.ttl };
  lastWaVersion = {
    version: out.version ? out.version.join('.') : null,
    source: out.source,
    at: new Date(nowMs).toISOString(),
    web_backoff_ate: waWeb429Ate > nowMs ? new Date(waWeb429Ate).toISOString() : null,
    ultima_web_boa: ultimaWebBoa ? ultimaWebBoa.join('.') : null
  };
  // só registra evento quando algo mudou (versão, origem ou erro): evita encher a lista a cada consulta
  const logKey = `${lastWaVersion.version}|${out.source}|${webError || ''}|${constError || ''}`;
  if (logKey !== lastWaVersionLogKey) {
    lastWaVersionLogKey = logKey;
    logEvent({ status: 'wa_version_resolved', version: lastWaVersion.version, source: out.source, web_error: webError, const_error: constError });
  }
  return waVersionCache;
}
// ==== WA_VERSION_END

function getPhoneVariants(rawPhone) {
  const clean = String(rawPhone || '').split('@')[0].split(':')[0].replace(/\D/g, '');
  if (!clean) return [];
  const variants = new Set([clean]);
  if (!clean.startsWith('55') && (clean.length === 10 || clean.length === 11)) {
    variants.add(`55${clean}`);
  }
  for (const num of Array.from(variants)) {
    if (num.startsWith('55')) {
      if (num.length === 13 && num[4] === '9') {
        variants.add(num.slice(0, 4) + num.slice(5));
      } else if (num.length === 12) {
        variants.add(num.slice(0, 4) + '9' + num.slice(4));
      }
    }
  }
  return Array.from(variants);
}

function registerLidMapping(lidJid, phoneJid) {
  if (!lidJid || !phoneJid) return;
  const cleanLid = String(lidJid).trim();
  const cleanPhone = String(phoneJid).split('@')[0].split(':')[0].replace(/\D/g, '');
  if (cleanLid.includes('@lid') && cleanPhone.length >= 10) {
    setBoundedMap(lidToPhoneMap, cleanLid, cleanPhone, 2000);
    for (const v of getPhoneVariants(cleanPhone)) {
      setBoundedMap(phoneToLidMap, v, cleanLid, 2000);
    }
  }
}

function cancelPendingFallbacksForContact(phone, remoteJid) {
  for (const [id, entry] of pendingRetryTimers.entries()) {
    if (
      (remoteJid && entry.remoteJid === remoteJid) ||
      (phone && entry.phone === phone)
    ) {
      clearTimeout(entry.timer);
      pendingRetryTimers.delete(id);
    }
  }
}

function markContactAsHumanActive(phone, remoteJid) {
  const now = Date.now();
  cancelPendingFallbacksForContact(phone, remoteJid);
  if (remoteJid) {
    setBoundedMap(humanActiveContacts, String(remoteJid).trim(), now, 2000);
  }
  if (phone) {
    for (const v of getPhoneVariants(phone)) {
      setBoundedMap(humanActiveContacts, v, now, 2000);
      const mappedLid = phoneToLidMap.get(v);
      if (mappedLid) {
        setBoundedMap(humanActiveContacts, mappedLid, now, 2000);
      }
    }
  }
}

function isContactHumanActive(phone, remoteJid) {
  const ttlMs = 24 * 60 * 60 * 1000;
  const now = Date.now();
  if (remoteJid && humanActiveContacts.has(String(remoteJid).trim())) {
    if (now - humanActiveContacts.get(String(remoteJid).trim()) < ttlMs) return true;
  }
  if (phone) {
    for (const v of getPhoneVariants(phone)) {
      if (humanActiveContacts.has(v) && (now - humanActiveContacts.get(v) < ttlMs)) {
        return true;
      }
    }
  }
  return false;
}

function extractMessageText(messageObj) {
  if (!messageObj) return '';
  const m =
    messageObj.ephemeralMessage?.message ||
    messageObj.viewOnceMessage?.message ||
    messageObj.viewOnceMessageV2?.message ||
    messageObj.documentWithCaptionMessage?.message ||
    messageObj.editedMessage?.message?.protocolMessage?.editedMessage ||
    messageObj;

  return (
    m.conversation ||
    m.extendedTextMessage?.text ||
    m.imageMessage?.caption ||
    m.videoMessage?.caption ||
    m.buttonsResponseMessage?.selectedDisplayText ||
    m.listResponseMessage?.title ||
    m.templateButtonReplyMessage?.selectedDisplayText ||
    ''
  );
}

function extractAudioObject(messageObj) {
  if (!messageObj) return null;
  const m =
    messageObj.ephemeralMessage?.message ||
    messageObj.viewOnceMessage?.message ||
    messageObj.viewOnceMessageV2?.message ||
    messageObj;
  return m.audioMessage || null;
}

// v12: mídia enviada pelo CELULAR do orientador (áudio, foto, PDF, vídeo...) vira uma linha curta no CRM.
// Só metadados: nada é baixado nem guardado (sem custo de rede, disco ou Supabase além de ~100 bytes na nota).
function fmtMediaDuration(sec) {
  const n = Math.round(Number(sec) || 0);
  if (!n) return '';
  return ` ${Math.floor(n / 60)}:${String(n % 60).padStart(2, '0')}`;
}

function describeOutboundMedia(messageObj) {
  if (!messageObj) return { kind: '', label: '' };
  const m =
    messageObj.ephemeralMessage?.message ||
    messageObj.viewOnceMessage?.message ||
    messageObj.viewOnceMessageV2?.message ||
    messageObj.documentWithCaptionMessage?.message ||
    messageObj;
  if (m.audioMessage) {
    return { kind: 'audio', label: `${m.audioMessage.ptt ? '🎙️ áudio de voz' : '🎵 áudio'}${fmtMediaDuration(m.audioMessage.seconds)}` };
  }
  if (m.imageMessage) return { kind: 'image', label: '📷 imagem' };
  if (m.videoMessage || m.ptvMessage) {
    return { kind: 'video', label: `🎬 vídeo${fmtMediaDuration((m.videoMessage || m.ptvMessage).seconds)}` };
  }
  if (m.documentMessage) {
    const name = String(m.documentMessage.fileName || '').replace(/[\u0000-\u001f"]+/g, '').trim().slice(0, 60);
    const isPdf = /pdf/i.test(String(m.documentMessage.mimetype || '')) || /\.pdf$/i.test(name);
    return { kind: 'document', label: `📄 ${isPdf ? 'PDF' : 'documento'}${name ? `: ${name}` : ''}` };
  }
  if (m.stickerMessage) return { kind: 'sticker', label: '🏷️ figurinha' };
  if (m.contactMessage || m.contactsArrayMessage) return { kind: 'contact', label: '👤 contato' };
  if (m.locationMessage || m.liveLocationMessage) return { kind: 'location', label: '📍 localização' };
  return { kind: '', label: '' };
}

// Mídia que o PRÓPRIO gateway acabou de enviar (PDF pelo CRM): o eco que o WhatsApp devolve não deve virar nota duplicada.
const gatewayMediaSends = new Map(); // chave (jid ou telefone) -> { kind, at }
const GATEWAY_MEDIA_ECHO_MS = 120000;

function markGatewayMediaSend(kind, ...jidsOrPhones) {
  const at = Date.now();
  for (const raw of jidsOrPhones) {
    if (!raw) continue;
    setBoundedMap(gatewayMediaSends, String(raw).trim(), { kind, at }, 500);
    for (const v of getPhoneVariants(raw)) setBoundedMap(gatewayMediaSends, v, { kind, at }, 500);
  }
}

function consumeGatewayMediaSend(kind, phone, remoteJid) {
  const keys = [String(remoteJid || '').trim(), ...getPhoneVariants(phone)].filter(Boolean);
  const now = Date.now();
  let hit = false;
  for (const k of keys) {
    const rec = gatewayMediaSends.get(k);
    if (rec && rec.kind === kind && now - rec.at <= GATEWAY_MEDIA_ECHO_MS) hit = true;
  }
  if (hit) for (const k of keys) gatewayMediaSends.delete(k);
  return hit;
}

function extractMetaAdTracking(messageObj) {
  if (!messageObj) return null;
  const m =
    messageObj.ephemeralMessage?.message ||
    messageObj.viewOnceMessage?.message ||
    messageObj.viewOnceMessageV2?.message ||
    messageObj;

  const ctx =
    m.extendedTextMessage?.contextInfo ||
    m.imageMessage?.contextInfo ||
    m.videoMessage?.contextInfo ||
    m.audioMessage?.contextInfo ||
    m.conversation?.contextInfo ||
    null;

  const ad = ctx?.externalAdReply;
  if (!ad && !ctx?.conversionSource && !ctx?.entryPointConversionSource) return null;

  const ctwaClid = ad?.ctwaClid || ctx?.ctwaClid || null;
  const sourceId = ad?.sourceId || null;
  const adTitle = ad?.title || ad?.body || null;
  const adSourceUrl = ad?.sourceUrl || null;
  const conversionSource = ctx?.conversionSource || ctx?.entryPointConversionSource || ad?.sourceType || null;

  if (!ctwaClid && !sourceId && !adTitle && !adSourceUrl) return null;

  return {
    ctwaClid,
    sourceId,
    adTitle,
    adSourceUrl,
    conversionSource
  };
}

async function executeLeanBackupToSupabase(unitId, authFolder, opts = {}) {
  if (!SUPABASE_KEY || !unitId) return;
  // v10: nunca grava snapshot de sessão removida (logout) e nunca duas vezes em paralelo na mesma unidade
  if (!sessions[unitId] || backupInFlight[unitId]) return;
  backupInFlight[unitId] = true;
  try {
    if (!fs.existsSync(authFolder)) return;
    const allFiles = fs.readdirSync(authFolder);
    if (!allFiles.includes('creds.json')) return;

    const snapshot = {};
    const credsPath = path.join(authFolder, 'creds.json');
    const credsRaw = fs.readFileSync(credsPath, 'utf-8');

    // v10: não sobrescreve um bom snapshot com creds.json cortado (escrita em andamento) ou de sessão ainda não pareada
    let credsParsed = null;
    try { credsParsed = JSON.parse(credsRaw); } catch {}
    if (!credsParsed || !credsParsed.me) {
      lastBackupResult = `skipped_creds_not_ready at ${new Date().toISOString()}`;
      return;
    }
    snapshot['creds.json'] = credsRaw;

    const newestFiles = (filterFn, limit) =>
      allFiles
        .filter(filterFn)
        .map((f) => {
          const fullPath = path.join(authFolder, f);
          let mtime = 0;
          try {
            const st = fs.statSync(fullPath);
            if (st.isFile()) mtime = st.mtimeMs;
          } catch {}
          return { name: f, fullPath, mtime };
        })
        .filter((item) => item.mtime > 0)
        .sort((a, b) => b.mtime - a.mtime)
        .slice(0, limit);

    // v14: a cópia antiga guardava só 60 sessões e NENHUMA chave de primeiro contato (pre-key). Depois de um reinício (deploy/queda),
    // o servidor do WhatsApp ainda oferecia essas chaves a clientes novos e o gateway não as tinha mais => primeira mensagem ilegível.
    // Agora guarda também todas as pre-key (arquivos minúsculos) e mais sessões.
    const recentKeyFiles = newestFiles(
      (f) => f !== 'creds.json' && (f.startsWith('session-') || f.startsWith('app-state-sync-key-')),
      BACKUP_MAX_SESSIONS
    );
    const preKeyFiles = newestFiles((f) => f.startsWith('pre-key-'), BACKUP_MAX_PREKEYS);
    // v10: mapa LID→telefone do Baileys (arquivos minúsculos) sobrevive ao deploy
    const lidFiles = newestFiles((f) => f.startsWith('lid-mapping-'), 200);

    for (const item of [...recentKeyFiles, ...preKeyFiles, ...lidFiles]) {
      try {
        snapshot[item.name] = fs.readFileSync(item.fullPath, 'utf-8');
      } catch {}
    }

    // v10.1: conteúdo idêntico ao último backup bem-sucedido => não gasta banda
    const snapHash = crypto
      .createHash('sha1')
      .update(Object.keys(snapshot).sort().map((k) => k + '\u0000' + snapshot[k]).join('\u0001'))
      .digest('hex');
    if (
      !opts.force &&
      lastBackupHash[unitId] === snapHash &&
      Date.now() - (lastBackupOkAt[unitId] || 0) < BACKUP_FORCE_REFRESH_MS
    ) {
      netStats.backupSkippedUnchanged++;
      lastBackupResult = `skipped_unchanged at ${new Date().toISOString()}`;
      return;
    }

    const backupBody = JSON.stringify([
      {
        id: `snapshot__${unitId}`,
        unit_id: String(unitId),
        data: snapshot,
        updated_at: new Date().toISOString()
      }
    ]);

    const endpoint = SUPABASE_URL + '/rest/v1/whatsapp_sessions?on_conflict=id';
    const res = await fetch(endpoint, {
      method: 'POST',
      headers: {
        apikey: SUPABASE_KEY,
        Authorization: `Bearer ${SUPABASE_KEY}`,
        'Content-Type': 'application/json',
        Prefer: 'resolution=merge-duplicates'
      },
      body: backupBody,
      signal: AbortSignal.timeout(opts.timeoutMs || 25000)
    });

    lastBackupTimestamp[unitId] = Date.now();

    if (!res.ok) {
      const errTxt = await res.text();
      lastBackupResult = `error_http_${res.status}: ${errTxt.slice(0, 80)}`;
    } else {
      lastBackupHash[unitId] = snapHash;
      lastBackupOkAt[unitId] = Date.now();
      netStats.backupBytes += backupBody.length;
      netStats.backupCount++;
      const snapNames = Object.keys(snapshot);
      lastBackupComposition[unitId] = {
        sessions: snapNames.filter((k) => k.startsWith('session-')).length,
        pre_keys: snapNames.filter((k) => k.startsWith('pre-key-')).length,
        local_pre_keys: allFiles.filter((f) => f.startsWith('pre-key-')).length, // se for maior que pre_keys, a cópia está truncada
        app_state_keys: snapNames.filter((k) => k.startsWith('app-state-sync-key-')).length,
        lid_mappings: snapNames.filter((k) => k.startsWith('lid-mapping-')).length,
        kb: Math.round(backupBody.length / 1024),
        at: new Date().toISOString()
      };
      lastBackupResult = `ok_lean (${Object.keys(snapshot).length} cloud / ${allFiles.length} local, ${Math.round(backupBody.length / 1024)} KB at ${new Date().toISOString()})`;
    }
  } catch (err) {
    lastBackupResult = `exception: ${err.message}`;
  } finally {
    backupInFlight[unitId] = false;
  }
}

function scheduleFolderBackupToSupabase(unitId, authFolder, forceImmediate = false) {
  if (!SUPABASE_KEY || !unitId) return;

  if (forceImmediate) {
    if (backupTimers[unitId]) {
      clearTimeout(backupTimers[unitId]);
      delete backupTimers[unitId];
    }
    executeLeanBackupToSupabase(unitId, authFolder);
    return;
  }

  if (backupTimers[unitId]) return;

  const lastRun = lastBackupTimestamp[unitId] || 0;
  const minIntervalMs = 45 * 60 * 1000;
  const elapsed = Date.now() - lastRun;
  const delayMs = elapsed > minIntervalMs ? 25000 : minIntervalMs;

  backupTimers[unitId] = setTimeout(async () => {
    delete backupTimers[unitId];
    await executeLeanBackupToSupabase(unitId, authFolder);
  }, delayMs);
}

// v14.2: logo depois de conectar, o backup imediato pode ser PULADO (ex.: creds.json ainda sendo gravado logo após o pareamento:
// "skipped_creds_not_ready") e o próximo só sairia ~45 min depois, deixando a nuvem sem cópia nesse intervalo. Aqui há duas tentativas extras
// (45 s e 4 min). Sem 'force': se nada mudou desde a última cópia boa, não envia nada (reconexões rotineiras não gastam banda).
const POST_OPEN_BACKUP_DELAYS_MS = [45 * 1000, 4 * 60 * 1000];
const postOpenBackupTimers = {};
function schedulePostOpenBackups(unitId, authFolder, delays = POST_OPEN_BACKUP_DELAYS_MS) {
  if (!SUPABASE_KEY || !unitId) return;
  for (const t of postOpenBackupTimers[unitId] || []) clearTimeout(t);
  postOpenBackupTimers[unitId] = delays.map((ms) => {
    const t = setTimeout(() => {
      if (shuttingDown || sessions[unitId]?.status !== 'connected') return;
      executeLeanBackupToSupabase(unitId, authFolder).catch(() => {});
    }, ms);
    if (typeof t.unref === 'function') t.unref();
    return t;
  });
}

async function restoreFolderFromSupabase(unitId, authFolder) {
  if (!SUPABASE_KEY || !unitId) return false;
  try {
    const snapId = `snapshot__${unitId}`;
    const endpoint = `${SUPABASE_URL}/rest/v1/whatsapp_sessions?id=eq.${encodeURIComponent(snapId)}&select=data`;
    const res = await fetch(endpoint, {
      signal: AbortSignal.timeout(20000),
      headers: { apikey: SUPABASE_KEY, Authorization: `Bearer ${SUPABASE_KEY}` }
    });
    if (!res.ok) return false;
    const rows = await res.json();
    const snapshot = rows?.[0]?.data;
    if (!snapshot || typeof snapshot !== 'object' || !snapshot['creds.json']) return false;

    fs.mkdirSync(authFolder, { recursive: true });
    for (const [fileName, content] of Object.entries(snapshot)) {
      if (typeof content === 'string') {
        fs.writeFileSync(path.join(authFolder, path.basename(fileName)), content, 'utf-8');
      }
    }
    const names = Object.keys(snapshot);
    lastRestoreComposition[unitId] = {
      files: names.length,
      sessions: names.filter((k) => k.startsWith('session-')).length,
      pre_keys: names.filter((k) => k.startsWith('pre-key-')).length,
      at: new Date().toISOString()
    };
    lastBackupResult = `restored (${Object.keys(snapshot).length} files)`;
    return true;
  } catch (err) {
    return false;
  }
}

async function deleteSnapshotFromSupabase(unitId) {
  delete lastBackupHash[unitId];
  delete lastBackupOkAt[unitId];
  if (!SUPABASE_KEY || !unitId) return;
  try {
    await fetch(
      `${SUPABASE_URL}/rest/v1/whatsapp_sessions?unit_id=eq.${encodeURIComponent(String(unitId))}`,
      {
        method: 'DELETE',
        signal: AbortSignal.timeout(15000),
        headers: { apikey: SUPABASE_KEY, Authorization: `Bearer ${SUPABASE_KEY}` }
      }
    );
  } catch {}
}

async function fetchUnitsFromSupabase() {
  if (!SUPABASE_KEY) return cachedUnits;
  try {
    const res = await fetch(
      `${SUPABASE_URL}/rest/v1/units?select=id,name,whatsapp_status,whatsapp_number&order=name.asc`,
      { signal: AbortSignal.timeout(15000), headers: { apikey: SUPABASE_KEY, Authorization: `Bearer ${SUPABASE_KEY}` } }
    );
    if (res.ok) {
      const data = await res.json();
      if (Array.isArray(data)) cachedUnits = data;
    }
  } catch {}
  return cachedUnits;
}

async function updateUnitInSupabase(unitId, status, phone = null) {
  if (!SUPABASE_KEY || !unitId) return;
  try {
    await fetch(`${SUPABASE_URL}/rest/v1/units?id=eq.${unitId}`, {
      method: 'PATCH',
      headers: {
        apikey: SUPABASE_KEY,
        Authorization: `Bearer ${SUPABASE_KEY}`,
        'Content-Type': 'application/json'
      },
      body: JSON.stringify({ whatsapp_status: status, whatsapp_number: phone }),
      signal: AbortSignal.timeout(15000)
    });
  } catch {}
}

async function postToCrmWebhook(payload) {
  const headers = { 'Content-Type': 'application/json', ...secretHeaders() };
  const body = JSON.stringify(payload);
  const RETRYABLE_NET = ['ECONNREFUSED', 'ENOTFOUND', 'EAI_AGAIN', 'ETIMEDOUT', 'UND_ERR_CONNECT_TIMEOUT'];
  for (let attempt = 1; attempt <= 2; attempt++) {
    try {
      const res = await fetch(WEBHOOK_URL, { method: 'POST', headers, body, signal: AbortSignal.timeout(58000) });
      const text = await res.text();
      netStats.webhookBytes += body.length;
      netStats.webhookCount++;
      // 429/502/503 = a Vercel nem chegou a processar: seguro repetir uma vez
      if ((res.status === 429 || res.status === 502 || res.status === 503) && attempt < 2) {
        await sleep(2500);
        continue;
      }
      return { res, body: text, attempt };
    } catch (err) {
      const code = err?.cause?.code || err?.code || '';
      if (attempt >= 2 || !RETRYABLE_NET.includes(code)) throw err;
      await sleep(2500);
    }
  }
  throw new Error('webhook_unreachable');
}

async function forwardToCrmWebhook({
  unitId,
  unitName,
  phone,
  remoteJid,
  senderName,
  text,
  audioBase64 = null,
  audioMimeType = null,
  adTracking = null,
  humanActive = false,
  fromMe
}) {
  try {
    const { res: whRes, body: whBody } = await postToCrmWebhook({
      unitId,
      unitName,
      phone,
      remoteJid,
      senderName,
      message: text,
      audioBase64,
      audioMimeType,
      adTracking,
      humanActive,
      fromMe
    });

    if (fromMe && whBody.includes('ignored_outbound_without_lead')) {
      markContactAsHumanActive(phone, remoteJid);
    }

    logEvent({
      status: audioBase64 ? 'audio_delivered_to_crm' : 'delivered_to_crm',
      unitName,
      phone,
      remoteJid,
      text: text || '[Áudio enviado p/ transcrição IA]',
      fromMe,
      humanActive,
      httpStatus: whRes.status,
      crmResponse: whBody.slice(0, 180)
    });
  } catch (err) {
    logEvent({ status: 'webhook_error', error: err.message });
  }
}

async function processIncomingMessage(unitId, unitName, fullMsg, sock) {
  const key = fullMsg?.key;
  const messageObj = fullMsg?.message;
  const pushName = fullMsg?.pushName;

  const remoteJid = key?.remoteJid || '';
  if (!remoteJid || remoteJid.includes('@g.us') || remoteJid.includes('status@broadcast') || remoteJid.includes('@newsletter')) {
    return;
  }

  const msgId = key?.id;

  if (key?.fromMe && msgId && messageObj) {
    setBoundedMap(sentProtoMessagesCache, msgId, messageObj, 800);
  }

  if (key.senderPn && remoteJid.includes('@lid')) {
    registerLidMapping(remoteJid, key.senderPn);
  }
  if (key.remoteJidAlt && remoteJid.includes('@lid')) {
    registerLidMapping(remoteJid, key.remoteJidAlt);
  }

  if (msgId && processedMsgIds.has(msgId)) return;

  const fromMe = Boolean(key.fromMe);

  // v10: após deploy o mapa LID→telefone (memória) zera; tenta recuperar do repositório do Baileys (se existir na versão instalada)
  if (remoteJid.includes('@lid') && !lidToPhoneMap.get(remoteJid) && !key.senderPn && !key.participantPn && !key.remoteJidAlt) {
    try {
      const pn = await sock?.signalRepository?.lidMapping?.getPNForLID?.(remoteJid);
      if (pn) registerLidMapping(remoteJid, pn);
    } catch {}
  }

  const mappedPhone = lidToPhoneMap.get(remoteJid) || '';
  const rawPhone =
    key.senderPn ||
    key.participantPn ||
    key.remoteJidAlt ||
    mappedPhone ||
    (remoteJid.includes('@lid') ? '' : remoteJid);

  const phone = String(rawPhone).split('@')[0].split(':')[0].replace(/\D/g, '');
  const senderName = pushName || 'Lead WhatsApp';

  if (fromMe) {
    if (!messageObj) return;
    const text = extractMessageText(messageObj);
    const textSignature = String(text || '').trim().slice(0, 50);
    if (textSignature && recentAiTexts.has(textSignature)) {
      if (msgId) addBoundedSet(processedMsgIds, msgId, 1000);
      logEvent({ status: 'ignored_ai_outbound_echo_by_text', msgId, phone });
      return;
    }
    markContactAsHumanActive(phone, remoteJid);
  }

  const humanCurrentlyActive = isContactHumanActive(phone, remoteJid);

  if (!fromMe && humanCurrentlyActive) {
    cancelPendingFallbacksForContact(phone, remoteJid);
    if (!messageObj) {
      logEvent({ status: 'ignored_retry_on_human_chat', phone, remoteJid });
      return;
    }
  }

  if (!messageObj) {
    if (!fromMe) {
      logEvent({ status: 'decrypt_retry_waiting', remoteJid, phone, msgId });
      if (phone && msgId && !pendingRetryTimers.has(msgId) && !humanCurrentlyActive) {
        const timer = setTimeout(async () => {
          pendingRetryTimers.delete(msgId);
          if (processedMsgIds.has(msgId) || isContactHumanActive(phone, remoteJid)) return;
          addBoundedSet(processedMsgIds, msgId, 1000);
          logEvent({ status: 'lid_safe_fallback_to_crm', phone, remoteJid });
          await forwardToCrmWebhook({
            unitId,
            unitName,
            phone,
            remoteJid,
            senderName,
            text: 'Olá! Gostaria de saber mais informações sobre os cursos.',
            fromMe: false
          });
        }, 6500);
        pendingRetryTimers.set(msgId, { timer, phone, remoteJid });
      }
    }
    return;
  }

  if (msgId && pendingRetryTimers.has(msgId)) {
    clearTimeout(pendingRetryTimers.get(msgId).timer);
    pendingRetryTimers.delete(msgId);
  }
  cancelPendingFallbacksForContact(phone, remoteJid);

  if (messageObj.protocolMessage || messageObj.senderKeyDistributionMessage || messageObj.reactionMessage) {
    return;
  }

  let text = extractMessageText(messageObj);

  if (fromMe) {
    const media = describeOutboundMedia(messageObj);
    if (media.kind) {
      // eco de mídia enviada pelo próprio gateway (PDF do CRM): já tem nota própria, não duplica
      if (consumeGatewayMediaSend(media.kind, phone, remoteJid)) {
        if (msgId) addBoundedSet(processedMsgIds, msgId, 1000);
        logEvent({ status: 'ignored_gateway_media_echo', msgId, phone, kind: media.kind });
        return;
      }
      // mídia enviada pelo celular sem legenda: registra uma linha curta (com legenda, o texto da legenda já é usado)
      if (!text) {
        text = `[${media.label}]`;
        logEvent({ status: 'outbound_media_from_phone', phone, kind: media.kind });
      }
    }
  }

  const audioObj = extractAudioObject(messageObj);
  const adTracking = !fromMe ? extractMetaAdTracking(messageObj) : null;
  let audioBase64 = null;
  let audioMimeType = null;

  if (!text && audioObj && !fromMe && phone) {
    const durationSec = Number(audioObj.seconds || 0);
    if (durationSec <= 95) {
      try {
        const buffer = await downloadMediaMessage(
          fullMsg,
          'buffer',
          {},
          { logger, reuploadRequest: sock?.updateMediaMessage }
        );
        if (buffer && buffer.length < 2.5 * 1024 * 1024) {
          audioBase64 = buffer.toString('base64');
          audioMimeType = audioObj.mimetype || 'audio/ogg';
        }
      } catch (audioErr) {
        logEvent({ status: 'audio_download_error', phone, error: audioErr.message });
      }
    }
  }

  if (!phone || (!text && !audioBase64)) {
    if (!fromMe) {
      logEvent({ status: 'ignored_non_text_or_unmapped_lid', remoteJid, phone });
    } else {
      // medição: o que o celular enviou e NÃO chegou ao CRM (número oculto/LID sem tradução ou tipo de mensagem desconhecido)
      logEvent({
        status: phone ? 'ignored_outbound_unsupported_type' : 'ignored_outbound_unmapped_lid',
        remoteJid,
        phone,
        types: Object.keys(messageObj || {}).slice(0, 4)
      });
    }
    return;
  }

  if (msgId) addBoundedSet(processedMsgIds, msgId, 1000);

  await forwardToCrmWebhook({
    unitId,
    unitName,
    phone,
    remoteJid,
    senderName,
    text,
    audioBase64,
    audioMimeType,
    adTracking,
    humanActive: humanCurrentlyActive,
    fromMe
  });
}

// v10: agenda a reconexão com backoff; ignora sockets antigos (substituídos) e respeita o desligamento do Render
function scheduleReconnect(unitId, unitName, session, statusCode) {
  if (shuttingDown || !session || session.superseded || sessions[unitId] !== session) return;
  if (session.reconnectTimer) clearTimeout(session.reconnectTimer);
  session.reconnectAttempts = (session.reconnectAttempts || 0) + 1;

  let retryMs;
  if (statusCode === DisconnectReason.restartRequired) {
    retryMs = randomBetween(500, 1500); // reinício exigido logo após parear o QR
  } else if (statusCode === DisconnectReason.connectionReplaced) {
    retryMs = randomBetween(25000, 40000); // outra instância assumiu (deploy em sobreposição): não brigar pela sessão
  } else if (session.reconnectAttempts <= 1) {
    retryMs = randomBetween(3000, 6000); // mesmo tempo de antes na 1ª queda
  } else {
    retryMs = Math.min(60000, randomBetween(3000, 6000) * 2 ** Math.min(session.reconnectAttempts - 1, 4));
  }

  session.reconnectTimer = setTimeout(() => {
    session.reconnectTimer = null;
    if (shuttingDown || session.superseded || sessions[unitId] !== session) return;
    startUnitWhatsApp(unitId, unitName).catch(() => {});
  }, retryMs);

  logEvent({
    status: 'reconnect_scheduled',
    unitId,
    unitName,
    inMs: retryMs,
    attempt: session.reconnectAttempts,
    statusCode: statusCode ?? null
  });
}

async function startUnitWhatsApp(unitId, unitName = 'Unidade MULT') {
  if (!unitId || shuttingDown) return;

  const existing = sessions[unitId];
  if (existing && (existing.status === 'connected' || existing.status === 'qr_ready')) {
    return existing;
  }
  // v10: já há uma inicialização recente em andamento: não abre um 2º socket para a mesma sessão
  if (existing && existing.status === 'starting' && !existing.superseded && Date.now() - (existing.startedAt || 0) < 90000) {
    return existing;
  }

  const authFolder = `./auth_info_${unitId}`;
  const prevAttempts = existing?.reconnectAttempts || 0;

  if (existing) {
    existing.superseded = true;
    if (existing.reconnectTimer) {
      clearTimeout(existing.reconnectTimer);
      existing.reconnectTimer = null;
    }
    try { existing.sock?.end?.(undefined); } catch {}
  }

  sessions[unitId] = {
    sock: null,
    qrCodeBase64: null,
    status: 'starting',
    phone: null,
    name: unitName,
    authFolder,
    startedAt: Date.now(),
    reconnectAttempts: prevAttempts,
    reconnectTimer: null,
    superseded: false,
    health: newHealth()
  };
  // contadores de reinício por silêncio sobrevivem ao reinício do socket (senão o cooldown nunca valeria)
  if (existing?.health) {
    sessions[unitId].health.lastSilenceRestartAt = existing.health.lastSilenceRestartAt;
    sessions[unitId].health.silenceRestarts = existing.health.silenceRestarts;
    // acumulados que precisam sobreviver às reconexões (senão somem a cada queda de ~50 min e não dá para investigar)
    for (const k of ['lateProcessed', 'lastLateAgeS', 'lastLateAt', 'statusBroadcastSeen', 'lastStatusBroadcastAt', 'lastClose']) {
      sessions[unitId].health[k] = existing.health[k];
    }
  }

  const session = sessions[unitId];

  try {
    if (!fs.existsSync(authFolder)) {
      await restoreFolderFromSupabase(unitId, authFolder);
    }

    const { state, saveCreds } = await useMultiFileAuthState(authFolder);
    let version = null;
    try {
      ({ version } = await resolveWaVersion());
    } catch (verErr) {
      // v10: sem rede para consultar a versão? usa a versão embutida do Baileys em vez de travar a unidade
      logEvent({ status: 'baileys_version_lookup_failed', unitId, error: verErr.message });
    }

    const sock = makeWASocket({
      ...(version ? { version } : {}),
      auth: {
        creds: state.creds,
        keys: makeCacheableSignalKeyStore(state.keys, logger)
      },
      printQRInTerminal: false,
      logger,
      browser: Browsers.ubuntu('Desktop'),
      markOnlineOnConnect: true,
      syncFullHistory: false,
      shouldSyncHistoryMessage: (msg) => allowHistorySync(unitId, msg),
      fireInitQueries: true,
      ...(IGNORE_STATUS_BROADCAST ? { shouldIgnoreJid: (jid) => jid === 'status@broadcast' } : {}),
      generateHighQualityLinkPreview: false,
      connectTimeoutMs: 60000,
      defaultQueryTimeoutMs: 60000,
      keepAliveIntervalMs: 20000,
      msgRetryCounterCache,
      patchMessageBeforeSending: (message) => {
        const requiresPatch = !!(
          message.buttonsMessage ||
          message.templateMessage ||
          message.listMessage
        );
        if (requiresPatch) {
          message = {
            viewOnceMessage: {
              message: {
                messageContextInfo: {
                  deviceListMetadataVersion: 2,
                  deviceListMetadata: {}
                },
                ...message
              }
            }
          };
        }
        return message;
      },
      getMessage: async (key) => {
        const protoMsg = sentProtoMessagesCache.get(key.id);
        if (protoMsg) {
          logEvent({ status: 'signal_retry_fulfilled_exact_proto', msgId: key.id, remoteJid: key.remoteJid });
          return protoMsg;
        }
        return undefined;
      }
    });

    session.sock = sock;

    sock.ev.on('creds.update', async () => {
      try { await saveCreds(); } catch (e) { logEvent({ status: 'save_creds_error', unitId, error: e.message }); }
      scheduleFolderBackupToSupabase(unitId, authFolder, false);
    });

    sock.ev.on('contacts.upsert', (contacts) => {
      for (const c of contacts) {
        if (c.lid && c.id) registerLidMapping(c.lid, c.id);
      }
    });

    sock.ev.on('contacts.update', (updates) => {
      for (const c of updates) {
        if (c.lid && c.id) registerLidMapping(c.lid, c.id);
      }
    });

    sock.ev.on('messaging-history.set', ({ contacts, messages }) => {
      let mappedCount = 0;
      if (Array.isArray(contacts)) {
        for (const c of contacts) {
          if (c.lid && c.id) {
            registerLidMapping(c.lid, c.id);
            mappedCount++;
          }
        }
      }
      if (Array.isArray(messages)) {
        for (const m of messages) {
          if (m?.key?.fromMe && m?.key?.remoteJid) {
            markContactAsHumanActive(m.key?.senderPn || m.key?.participantPn, m.key.remoteJid);
          }
        }
      }
      logEvent({
        status: 'history_bootstrap_synced',
        contactsMapped: mappedCount,
        historyMessagesInspected: Array.isArray(messages) ? messages.length : 0
      });
      scheduleFolderBackupToSupabase(unitId, authFolder, false);
    });

    sock.ev.on('connection.update', async (update) => {
      // v10: ignora eventos de sockets antigos (já substituídos por um novo)
      if (session.superseded || sessions[unitId] !== session) return;
      try {
        const { connection, lastDisconnect, qr } = update;

        if (qr) {
          session.qrCodeBase64 = await QRCode.toDataURL(qr);
          session.status = 'qr_ready';
        }

        if (connection === 'close') {
          const statusCode = lastDisconnect?.error?.output?.statusCode;
          const loggedOut = statusCode === DisconnectReason.loggedOut;
          session.status = 'disconnected';
          session.qrCodeBase64 = null;
          session.phone = null;
          // v11: motivo detalhado da queda (investigar o "stream errored out" que derruba as sessões a cada ~50 min)
          let closeInfo = null;
          try {
            const err = lastDisconnect?.error;
            const node = err?.data;
            const child = Array.isArray(node?.content) ? node.content[0] : null;
            closeInfo = {
              at: new Date().toISOString(),
              status_code: statusCode ?? null,
              reason: String(err?.message || '').slice(0, 120) || null,
              node_tag: node?.tag || null,
              ack_class: child?.attrs?.class || null,
              ack_type: child?.attrs?.type || null,
              uptime_min: session.health?.connectedAt ? Math.round((Date.now() - session.health.connectedAt) / 60000) : null
            };
            if (session.health) session.health.lastClose = closeInfo;
          } catch {}
          logEvent({ status: 'connection_closed', unitId, unitName, statusCode: statusCode ?? null, loggedOut, close: closeInfo });

          if (loggedOut) {
            await updateUnitInSupabase(unitId, 'disconnected', null);
            try { fs.rmSync(authFolder, { recursive: true, force: true }); } catch {}
            await deleteSnapshotFromSupabase(unitId);
            delete sessions[unitId];
          } else {
            // v10: agenda a reconexão ANTES de falar com o Supabase (uma lentidão lá não atrasa mais o retorno)
            scheduleReconnect(unitId, unitName, session, statusCode);
            await updateUnitInSupabase(unitId, 'disconnected', null);
          }
        } else if (connection === 'open') {
          session.status = 'connected';
          session.qrCodeBase64 = null;
          session.reconnectAttempts = 0;
          if (session.health) session.health.connectedAt = Date.now();
          const rawUserId = sock?.user?.id || '';
          session.phone = rawUserId ? rawUserId.split(':')[0].split('@')[0] : 'Ativo';
          logEvent({ status: 'connection_open', unitId, unitName, phone: session.phone });
          await updateUnitInSupabase(unitId, 'connected', session.phone);
          scheduleFolderBackupToSupabase(unitId, authFolder, true);
          schedulePostOpenBackups(unitId, authFolder);
        }
      } catch (err) {
        logEvent({ status: 'connection_update_error', unitId, error: err.message });
      }
    });

    sock.ev.on('messages.upsert', async (m) => {
      if (Array.isArray(m.messages)) {
        for (const msg of m.messages) {
          if (msg?.key?.fromMe && msg?.key?.id && msg?.message) {
            setBoundedMap(sentProtoMessagesCache, msg.key.id, msg.message, 800);
          }
        }
      }

      // saúde de recebimento: qualquer lote que chegue prova que o socket está ouvindo
      try {
        const h = session.health;
        if (h && Array.isArray(m.messages)) {
          const t = Date.now();
          h.upsertBatches++;
          h.lastAnyAt = t;
          for (const msg of m.messages) {
            if (msg?.key?.remoteJid === 'status@broadcast') { h.statusBroadcastSeen++; h.lastStatusBroadcastAt = t; }
            if (msg?.key?.fromMe) { h.outboundSeen++; continue; }
            h.inboundMsgs++;
            h.lastInboundAt = t;
            const rj = String(msg?.key?.remoteJid || '');
            if (rj.endsWith('@s.whatsapp.net') || rj.endsWith('@lid')) h.lastDirectInboundAt = t;
            if (!msg?.message) { h.undecryptable++; h.lastUndecryptableAt = t; }
          }
        }
      } catch {}

      if (m.type !== 'notify' && m.type !== 'append') return;
      let lateInBatch = 0;
      for (const msg of m.messages) {
        const msgTimestamp = Number(msg.messageTimestamp || 0);
        const nowSec = Math.floor(Date.now() / 1000);
        const ageS = msgTimestamp > 0 ? nowSec - msgTimestamp : 0;
        const jidStr = String(msg.key?.remoteJid || '');
        const nonContact = jidStr.includes('@g.us') || jidStr === 'status@broadcast' || jidStr.includes('@newsletter');
        let verdict = classifyIncomingAge({ batchType: m.type, fromMe: Boolean(msg.key?.fromMe), ageS, lateInBatch });
        if (verdict === 'late' && nonContact) verdict = 'skip'; // grupos, status e canais: nunca processar atrasados
        if (verdict === 'skip') {
          if (session.health) { session.health.skippedOld++; session.health.lastSkippedOldAgeS = ageS; }
          if (msg.key?.fromMe) {
            markContactAsHumanActive(msg.key?.senderPn, msg.key?.remoteJid);
          } else if (!nonContact) {
            logEvent({ status: 'late_message_skipped', unitId, age_s: ageS, jid: maskJid(msg.key?.remoteJid), batch_type: m.type });
          }
          continue;
        }
        if (verdict === 'late') {
          lateInBatch++;
          if (session.health) { session.health.lateProcessed++; session.health.lastLateAgeS = ageS; session.health.lastLateAt = Date.now(); }
          logEvent({ status: 'late_message_processing', unitId, age_s: ageS, jid: maskJid(msg.key?.remoteJid), batch_type: m.type });
        }
        try {
          await processIncomingMessage(unitId, unitName, msg, sock);
        } catch (procErr) {
          logEvent({ status: 'process_message_error', unitId, error: procErr.message });
        }
      }
    });

    sock.ev.on('messages.update', async (updates) => {
      for (const u of updates) {
        if (u.update?.message) {
          try {
            await processIncomingMessage(
              unitId,
              unitName,
              { key: u.key, message: u.update.message, pushName: u.update.pushName || 'Lead WhatsApp' },
              sock
            );
          } catch (procErr) {
            logEvent({ status: 'process_message_error', unitId, error: procErr.message });
          }
        }
      }
    });
  } catch (err) {
    console.error(`[${unitName}] Erro Baileys:`, err.message);
    logEvent({ status: 'start_unit_error', unitId, unitName, error: err.message });
    // v10: antes a unidade ficava presa em "starting" para sempre; agora tenta de novo com backoff
    if (sessions[unitId] === session && !session.superseded) {
      session.status = 'disconnected';
      scheduleReconnect(unitId, unitName, session, null);
    }
  }
}

async function restoreAllSessionsOnBoot() {
  // v10: se o Supabase estiver instável no boot, tenta de novo (antes nenhuma unidade subia até o próximo restart)
  let units = [];
  for (let attempt = 1; attempt <= 8 && !shuttingDown; attempt++) {
    units = await fetchUnitsFromSupabase();
    if (units.length || !SUPABASE_KEY) break;
    logEvent({ status: 'boot_units_empty_retry', attempt });
    await sleep(15000);
  }

  // v10: no deploy do Render a instância antiga ainda está viva por alguns segundos. Quem precisa restaurar da nuvem espera um
  // pouco para ler o backup MAIS RECENTE (a antiga salva ao receber o SIGTERM) e para não disputar a sessão com ela.
  const needsCloudRestore = units.some((u) => !fs.existsSync(`./auth_info_${u.id}`));
  if (needsCloudRestore && BOOT_CLOUD_RESTORE_DELAY_MS > 0) {
    const remaining = BOOT_CLOUD_RESTORE_DELAY_MS - (Date.now() - startedAtMs);
    if (remaining > 0) {
      logEvent({ status: 'boot_waiting_for_old_instance', waitMs: remaining });
      await sleep(remaining);
    }
  }

  for (const unit of units) {
    if (shuttingDown) return;
    const folder = `./auth_info_${unit.id}`;
    const hasLocal = fs.existsSync(folder);
    const restoredCloud = !hasLocal ? await restoreFolderFromSupabase(unit.id, folder) : true;

    if (hasLocal || restoredCloud) {
      startUnitWhatsApp(unit.id, unit.name);
      await sleep(1500);
    } else if (unit.whatsapp_status === 'connected') {
      await updateUnitInSupabase(unit.id, 'disconnected', null);
    }
  }
}

// RELÓGIO DESPERTADOR INTERNO NATIVO (a cada 10 min aciona a régua automática de FUP na Vercel para as unidades conectadas)
async function triggerAutomatedFollowupCron() {
  // v10: nunca duas chamadas simultâneas (evita disparo duplicado quando a Vercel demora)
  if (shuttingDown || fupCronInFlight) return;
  fupCronInFlight = true;
  try {
    const hasConnectedUnit = Object.values(sessions).some((s) => s?.status === 'connected');
    if (!hasConnectedUnit) return;

    const nowBr = new Date(new Date().toLocaleString('en-US', { timeZone: 'America/Sao_Paulo' }));
    const day = nowBr.getDay();
    const hour = nowBr.getHours();

    if (day === 0 || hour < 8 || hour >= 20 || (day === 6 && hour >= 14)) {
      return;
    }

    const res = await fetch(FOLLOWUP_CRON_URL, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', ...secretHeaders() },
      body: JSON.stringify({
        mode: 'cron_all_units',
        limit: FUP_CRON_LIMIT
      }),
      signal: AbortSignal.timeout(65000)
    });
    const data = await res.json().catch(() => ({}));
    lastAutoFupTriggerResult = res.ok
      ? `ok_sent_${data.sentCount || 0}_at_${new Date().toISOString()}`
      : `error_http_${res.status}_at_${new Date().toISOString()}`;
  } catch (err) {
    lastAutoFupTriggerResult = `error: ${err.message}`;
  } finally {
    fupCronInFlight = false;
  }
}

setInterval(triggerAutomatedFollowupCron, FUP_CRON_INTERVAL_MIN * 60 * 1000);

async function sendHumanizedMessage(unitId, targetJid, mappedLid, messageText) {
  messageText = String(messageText ?? '');
  const session = sessions[unitId];
  if (!session || session.status !== 'connected' || !session.sock) {
    throw new Error('Sessão da unidade desconectada.');
  }
  const sock = session.sock;

  const textKey = String(messageText || '').trim().slice(0, 50);
  if (textKey) {
    addBoundedSet(recentAiTexts, textKey, 500);
    setTimeout(() => recentAiTexts.delete(textKey), 90000);
  }

  await sleep(randomBetween(700, 1200));

  const activeChatJid = mappedLid || targetJid;

  try {
    await sock.presenceSubscribe(activeChatJid);
    await sock.sendPresenceUpdate('composing', activeChatJid);
  } catch {}

  const typingTimeMs = Math.min(Math.max(messageText.length * 24, 1800), 3800) + randomBetween(200, 500);
  await sleep(typingTimeMs);

  try {
    await sock.sendPresenceUpdate('paused', activeChatJid);
  } catch {}

  await sleep(randomBetween(200, 400));

  const sentMsg = await sock.sendMessage(targetJid, { text: messageText });

  if (sentMsg?.key?.id && sentMsg?.message) {
    setBoundedMap(sentProtoMessagesCache, sentMsg.key.id, sentMsg.message, 800);
    addBoundedSet(processedMsgIds, sentMsg.key.id, 1000);
  }

  return sentMsg;
}

function enqueueUnitSend(unitId, taskFn) {
  if (!sendQueues[unitId]) {
    sendQueues[unitId] = Promise.resolve();
  }
  pendingSendCount[unitId] = (pendingSendCount[unitId] || 0) + 1;
  const nextTask = sendQueues[unitId].then(async () => {
    try {
      activeSends++;
      let result;
      try {
        result = await taskFn();
      } finally {
        activeSends--;
      }
      await sleep(randomBetween(4000, 7500));
      return result;
    } catch (err) {
      logEvent({ status: 'async_send_error', unitId, error: err.message });
    } finally {
      pendingSendCount[unitId] = Math.max(0, (pendingSendCount[unitId] || 1) - 1);
    }
  });
  sendQueues[unitId] = nextTask.catch(() => {});
  return nextTask;
}

app.get('/', async (req, res) => {
  res.setHeader('Content-Type', 'text/html; charset=utf-8');
  // v10: com ADMIN_KEY definida, o painel pede a chave (responde 200 para não derrubar health checks do Render)
  if (!isAdminAuthorized(req, res)) {
    return res.status(200).send('<div style="font-family:sans-serif;text-align:center;padding:50px;background:#0f172a;color:#fff;min-height:100vh;"><h1 style="color:#f97316;">🔒 Painel restrito</h1><p style="color:#94a3b8;">Abra esta página com <code>?key=SUA_ADMIN_KEY</code> uma vez.</p></div>');
  }
  const units = await fetchUnitsFromSupabase();

  const cardsHtml = units.map((u) => {
    const s = sessions[u.id] || { status: 'idle', phone: null };
    const isConn = s.status === 'connected';
    const displayPhone = s.phone || u.whatsapp_number || 'Ativo';
    const statusLabel = isConn ? ('✅ Conectado (' + displayPhone + ')') : '⚪ Desconectado';

    return `
      <div style="background:#1e293b;padding:24px;border-radius:12px;width:290px;border:1px solid ${isConn ? '#22c55e' : '#334155'};">
        <h2 style="margin:0 0 10px 0;color:#f8fafc;font-size:20px;">📍 ${escapeHtml(u.name)}</h2>
        <p style="color:${isConn ? '#22c55e' : '#94a3b8'};font-weight:bold;min-height:24px;">
          ${statusLabel}
        </p>
        <a href="/connect/${u.id}" style="display:inline-block;margin-top:12px;padding:10px 20px;background:${isConn ? '#334155' : '#f97316'};color:#fff;text-decoration:none;border-radius:8px;font-weight:bold;">
          ${isConn ? 'Ver Status / Desconectar' : '📱 Gerar QR Code'}
        </a>
      </div>
    `;
  }).join('');

  res.send(`
    <div style="font-family:sans-serif;text-align:center;padding:50px;background:#0f172a;color:#fff;min-height:100vh;">
      <h1 style="color:#f97316;">🛡️ Central WhatsApp Multi-Unidades - MULT Profissões</h1>
      <p style="color:#94a3b8;margin-bottom:35px;">Motor Oficial v10 (Strict Unit Session Isolation + Full History + Auto-FUP Cron + Deploy-Safe Sessions):</p>
      <div style="display:flex;gap:24px;justify-content:center;flex-wrap:wrap;max-width:1000px;margin:0 auto;">
        ${cardsHtml || '<p>Nenhuma unidade encontrada.</p>'}
      </div>
    </div>
  `);
});

// Rota amigável caso o gestor acesse /connect/:unitId/status no navegador
app.get('/connect/:unitId/status', (req, res) => {
  const unitId = req.params.unitId;
  const s = sessions[unitId] || { name: 'Unidade', status: 'disconnected', phone: null };
  res.json({
    unitId,
    name: s.name,
    status: s.status,
    phone: s.phone,
    last_cloud_backup: lastBackupResult,
    last_auto_fup_cron: lastAutoFupTriggerResult
  });
});

app.get('/connect/:unitId', async (req, res) => {
  if (!adminGate(req, res)) return;
  const unitId = req.params.unitId;
  const units = await fetchUnitsFromSupabase();
  const unit = units.find((u) => String(u.id) === String(unitId));
  if (!unit) return res.status(404).send('Unidade não encontrada.');

  if (!sessions[unitId] || sessions[unitId].status === 'disconnected') {
    startUnitWhatsApp(unitId, unit.name);
  }

  const s = sessions[unitId] || { status: 'starting' };
  const displayPhone = s.phone || unit.whatsapp_number || 'Ativo';
  res.setHeader('Content-Type', 'text/html; charset=utf-8');

  if (s.status === 'connected') {
    return res.send(`
      <div style="font-family:sans-serif;text-align:center;padding:50px;background:#0f172a;color:#fff;min-height:100vh;">
        <a href="/" style="color:#94a3b8;text-decoration:none;">← Voltar para Todas as Unidades</a>
        <h1 style="color:#22c55e;margin-top:25px;">✅ WhatsApp ${escapeHtml(unit.name)} Conectado!</h1>
        <p style="font-size:18px;">Aparelho ativo: <strong>${displayPhone}</strong></p>
        <form method="POST" action="/logout/${unit.id}" style="margin-top:30px;">
          <button type="submit" style="padding:10px 20px;background:#ef4444;color:#fff;border:none;border-radius:8px;cursor:pointer;font-weight:bold;">
            🔌 Desconectar e Limpar Sessão (Resetar Chaves)
          </button>
        </form>
      </div>
    `);
  }

  if (s.status === 'qr_ready' && s.qrCodeBase64) {
    return res.send(`
      <div style="font-family:sans-serif;text-align:center;padding:40px;background:#0f172a;color:#fff;min-height:100vh;">
        <a href="/" style="color:#94a3b8;text-decoration:none;">← Voltar para Todas as Unidades</a>
        <h1 style="color:#f97316;margin-top:20px;">📱 Conectar Unidade: ${escapeHtml(unit.name)}</h1>
        <p>Abra o WhatsApp da unidade <strong>${escapeHtml(unit.name)}</strong> > Aparelhos Conectados > Conectar um aparelho:</p>
        <div style="background:#fff;padding:20px;display:inline-block;border-radius:16px;margin-top:15px;">
          <img src="${s.qrCodeBase64}" style="width:280px;height:280px;" />
        </div>
        <p style="color:#94a3b8;margin-top:20px;">A página atualiza sozinha a cada 8 segundos.</p>
        <script>setTimeout(() => location.reload(), 8000);</script>
      </div>
    `);
  }

  return res.send(`
    <div style="font-family:sans-serif;text-align:center;padding:50px;background:#0f172a;color:#fff;min-height:100vh;">
      <h2>⏳ Preparando conexão para ${escapeHtml(unit.name)}...</h2>
      <form method="POST" action="/logout/${unit.id}" style="margin-top:25px;">
        <button type="submit" style="padding:8px 16px;background:#475569;color:#fff;border:none;border-radius:6px;cursor:pointer;">
          Forçar Limpeza de Sessão Antiga e Gerar Novo QR
        </button>
      </form>
      <script>setTimeout(() => location.reload(), 4000);</script>
    </div>
  `);
});

app.post('/logout/:unitId', async (req, res) => {
  if (!adminGate(req, res)) return;
  const unitId = req.params.unitId;
  try {
    const s = sessions[unitId];
    if (s) {
      // v10: marca como substituída para o "close" deste socket não disparar uma reconexão duplicada
      s.superseded = true;
      if (s.reconnectTimer) clearTimeout(s.reconnectTimer);
    }
    if (s?.sock) {
      try { s.sock.end(undefined); } catch {}
    }
    const folder = s?.authFolder || `./auth_info_${unitId}`;
    try { fs.rmSync(folder, { recursive: true, force: true }); } catch {}
    await deleteSnapshotFromSupabase(unitId);
    delete sessions[unitId];
    await updateUnitInSupabase(unitId, 'disconnected', null);
  } catch (err) {
    console.error('Erro no logout seguro:', err.message);
  }
  res.redirect(`/connect/${unitId}`);
});

app.get('/health', (req, res) => {
  res.json({ ok: true, uptime_s: Math.round(process.uptime()), shutting_down: shuttingDown });
});

// v14: teste manual do aviso de unidade surda (só com ADMIN_KEY definida; no máx. 1 teste a cada 2 min)
let lastDeafAlertTestAt = 0;
app.get('/deaf-alert-test', async (req, res) => {
  if (!ADMIN_KEY) return res.status(403).json({ error: 'Defina ADMIN_KEY para usar este teste.' });
  if (!adminGate(req, res)) return;
  if (!DEAF_ALERT_TO) return res.json({ ok: false, error: 'Aviso desligado (ALERT_WHATSAPP vazio ou off).' });
  if (Date.now() - lastDeafAlertTestAt < 120000) return res.status(429).json({ ok: false, error: 'Aguarde 2 minutos entre testes.' });
  lastDeafAlertTestAt = Date.now();
  const ok = await deliverDeafAlert('test', null, 'teste', buildDeafAlertText('test', 'teste'));
  res.json({ ok, to: `***${DEAF_ALERT_TO.slice(-4)}`, last: deafAlertLast });
});

app.get('/status', (req, res) => {
  // v10: com ADMIN_KEY definida, quem não tem a chave vê só o resumo sem telefones nem eventos
  if (!isAdminAuthorized(req, res)) {
    const brief = {};
    for (const [id, s] of Object.entries(sessions)) brief[id] = { name: s.name, status: s.status };
    return res.json({ engine: 'native_multifile_v10_strict_unit_isolation', active_sessions: Object.keys(sessions).length, units: brief });
  }
  const summary = {};
  for (const [id, s] of Object.entries(sessions)) {
    let fileCount = 0;
    try {
      if (s.authFolder && fs.existsSync(s.authFolder)) {
        fileCount = fs.readdirSync(s.authFolder).length;
      }
    } catch {}
    summary[id] = { name: s.name, status: s.status, phone: s.phone, auth_files_on_disk: fileCount, reconnect_attempts: s.reconnectAttempts || 0, health: healthSummary(s) };
  }
  const memMb = Math.round(process.memoryUsage().rss / 1024 / 1024);
  res.json({
    engine: 'native_multifile_v10_strict_unit_isolation',
    memory_rss_mb: `${memMb} MB`,
    wa_version: lastWaVersion,
    baileys_version: baileysInstalledVersion,
    log_level: LOG_LEVEL,
    late_messages: { process: LATE_MSG_PROCESS, max_age_min: Math.round(LATE_MSG_MAX_AGE_S / 60), max_per_batch: LATE_MSG_MAX_PER_BATCH },
    ignore_status_broadcast: IGNORE_STATUS_BROADCAST,
    deaf_alert: deafAlertStatus(),
    silence_watchdog: { auto_restart: SILENCE_AUTO_RESTART, silence_min: SILENCE_RESTART_MIN, cooldown_min: SILENCE_COOLDOWN_MIN, business_hours_br: SILENCE_BUSINESS_HOURS },
    lid_mappings_in_memory: lidToPhoneMap.size,
    last_cloud_backup: lastBackupResult,
    backup_composition: { last_backup: lastBackupComposition, last_restore: lastRestoreComposition, max_sessions: BACKUP_MAX_SESSIONS, max_prekeys: BACKUP_MAX_PREKEYS },
    last_auto_fup_cron: lastAutoFupTriggerResult,
    active_sessions: Object.keys(sessions).length,
    webhook_url_configured: WEBHOOK_URL,
    units: summary,
    last_webhook_events: recentEvents,
    uptime_s: Math.round(process.uptime()),
    shutting_down: shuttingDown,
    net_stats: (() => {
      const upH = Math.max(process.uptime() / 3600, 0.05);
      return {
        ...netStats,
        backup_interval_min: BACKUP_INTERVAL_MIN,
        backup_avg_kb: netStats.backupCount ? Math.round(netStats.backupBytes / netStats.backupCount / 102.4) / 10 : null,
        backup_projected_mb_month: Math.round((netStats.backupBytes / upH) * 24 * 30 / 1e6),
        webhook_projected_mb_month: Math.round((netStats.webhookBytes / upH) * 24 * 30 / 1e6),
        since_hours: Math.round(upH * 10) / 10
      };
    })(),
    send_queue_pending: pendingSendCount,
    security: {
      admin_key_enabled: Boolean(ADMIN_KEY),
      webhook_secret_enabled: Boolean(WEBHOOK_SHARED_SECRET),
      api_key_is_legacy_default: API_KEY === 'multZap2026!secret'
    }
  });
});

app.post('/send', async (req, res) => {
  const token = req.headers['apikey'] || req.headers['authorization']?.replace('Bearer ', '');
  if (!safeEqual(token, API_KEY)) return res.status(401).json({ error: 'Não autorizado' });

  // v10: durante o deploy do Render o chamador recebe um erro claro (e pode reenviar), em vez de a mensagem se perder na fila
  if (shuttingDown) {
    return res.status(503).json({ status: 'error', error: 'Gateway reiniciando (deploy). Tente novamente em instantes.', retryable: true });
  }

  try {
    const { phone, remoteJid, message, unitId, waitForDelivery } = req.body || {};
    const requestedUnitId = unitId ? String(unitId).trim() : null;

    // ISOLAMENTO ESTRITO DE SESSÃO POR UNIDADE:
    // Exige que unitId seja informado e que a própria unidade esteja 'connected'.
    // NUNCA mais empresta o chip conectado de outra unidade!
    if (!requestedUnitId || requestedUnitId === 'master') {
      return res.status(400).json({
        status: 'error',
        error: 'Envio recusado: unitId da unidade é obrigatório.'
      });
    }

    const unitSession = sessions[requestedUnitId];
    if (!unitSession || unitSession.status !== 'connected' || !unitSession.sock) {
      logEvent({
        status: 'blocked_send_unit_disconnected',
        unitId: requestedUnitId,
        unitName: unitSession?.name || requestedUnitId,
        phone
      });
      return res.status(400).json({
        status: 'error',
        error: `O WhatsApp da unidade (${unitSession?.name || requestedUnitId}) não está conectado no momento.`,
        unitId: requestedUnitId
      });
    }

    let cleanPhone = String(phone || '').replace(/\D/g, '');
    if (!cleanPhone.startsWith('55') && cleanPhone.length <= 11) {
      cleanPhone = `55${cleanPhone}`;
    }

    const messageText = String(message ?? '');
    if (!messageText.trim()) {
      return res.status(400).json({ status: 'error', error: 'Mensagem vazia.' });
    }
    if (cleanPhone.length < 10) {
      return res.status(400).json({ status: 'error', error: 'Telefone inválido.' });
    }
    if ((pendingSendCount[requestedUnitId] || 0) >= MAX_SEND_QUEUE_PER_UNIT) {
      return res.status(429).json({ status: 'error', error: 'Fila de envio da unidade cheia. Tente novamente em instantes.', retryable: true });
    }

    const textKey = messageText.trim().slice(0, 50);
    if (textKey) {
      addBoundedSet(recentAiTexts, textKey, 500);
      setTimeout(() => recentAiTexts.delete(textKey), 120000);
    }

    // v10: cada envio ganha um requestId para confirmar a entrega real (waitForDelivery ou GET /send/status/:id)
    const requestId = crypto.randomUUID();
    const track = (rec) =>
      setBoundedMap(
        sendResults,
        requestId,
        { requestId, unitId: requestedUnitId, phone: cleanPhone, at: new Date().toISOString(), ...rec },
        500
      );
    track({ status: 'queued' });
    let settle;
    const done = new Promise((resolve) => { settle = resolve; });
    const finish = (rec) => { track(rec); settle(rec); };

    enqueueUnitSend(requestedUnitId, async () => {
      try {
        const sock = sessions[requestedUnitId]?.sock;
        if (!sock || sessions[requestedUnitId]?.status !== 'connected') {
          finish({ status: 'failed', error: 'unit_disconnected_before_send' });
          return;
        }

        const candidates = getPhoneVariants(cleanPhone);

        let mappedLid = remoteJid && String(remoteJid).includes('@lid') ? String(remoteJid).trim() : null;
        if (!mappedLid) {
          for (const num of candidates) {
            if (phoneToLidMap.has(num)) {
              mappedLid = phoneToLidMap.get(num);
              break;
            }
          }
        }

        let targetJid = `${cleanPhone}@s.whatsapp.net`;
        let jidVerified = false;
        for (const num of candidates) {
          try {
            const [result] = await sock.onWhatsApp(num);
            if (result && result.exists && result.jid) {
              targetJid = result.jid;
              jidVerified = true;
              break;
            }
          } catch {}
        }

        const sent = await sendHumanizedMessage(requestedUnitId, targetJid, mappedLid, messageText);
        logEvent({
          status: 'outbound_sent_ok',
          unitId: requestedUnitId,
          unitName: sessions[requestedUnitId]?.name,
          targetJid,
          mappedLid: mappedLid || null,
          jidVerified,
          msgId: sent?.key?.id || null
        });
        finish({ status: 'sent', msgId: sent?.key?.id || null, targetJid, jidVerified });
        return sent;
      } catch (err) {
        finish({ status: 'failed', error: err.message });
        throw err;
      }
    });

    const base = {
      unitIdUsed: requestedUnitId,
      unitName: unitSession.name,
      phone: cleanPhone,
      requestId
    };

    if (waitForDelivery === true || waitForDelivery === 'true') {
      const rec = await Promise.race([done, sleep(45000).then(() => null)]);
      if (rec?.status === 'sent') return res.status(200).json({ status: 'sent', ...base, msgId: rec.msgId, jidVerified: rec.jidVerified });
      if (rec?.status === 'failed') return res.status(502).json({ status: 'error', ...base, error: rec.error });
      return res.status(200).json({ status: 'queued_humanized', ...base, delivery: 'pending' });
    }

    return res.status(200).json({ status: 'queued_humanized', ...base });
  } catch (err) {
    return res.status(500).json({ error: err.message });
  }
});

// ───────────────────────────────────────────────────────────────────────────────────────────────
// v11: ENVIO DE DOCUMENTO (PDF) PELO CRM — endpoint novo e isolado; o /send de texto não foi alterado.
// O arquivo chega em base64 (já limitado pelo CRM a 3 MB), é enviado e descartado: nada é gravado em disco.
// ───────────────────────────────────────────────────────────────────────────────────────────────
const MAX_DOC_BYTES = 3 * 1024 * 1024 + 64 * 1024;

function safeDocName(name) {
  const base = String(name || 'documento.pdf').split(/[\\/]/).pop().replace(/[\u0000-\u001f<>:"|?*]+/g, '').trim();
  const withExt = /\.pdf$/i.test(base) ? base : `${base || 'documento'}.pdf`;
  return withExt.slice(-120);
}

async function sendHumanizedDocument(unitId, targetJid, mappedLid, buffer, fileName, caption) {
  const session = sessions[unitId];
  if (!session || session.status !== 'connected' || !session.sock) {
    throw new Error('Sessão da unidade desconectada.');
  }
  const sock = session.sock;
  const activeChatJid = mappedLid || targetJid;
  await sleep(randomBetween(700, 1200));
  try {
    await sock.presenceSubscribe(activeChatJid);
    await sock.sendPresenceUpdate('composing', activeChatJid);
  } catch {}
  await sleep(randomBetween(1200, 2000));
  try {
    await sock.sendPresenceUpdate('paused', activeChatJid);
  } catch {}
  const content = { document: buffer, mimetype: 'application/pdf', fileName };
  if (caption) content.caption = caption;
  // marca ANTES de enviar: o eco do WhatsApp pode chegar antes do sendMessage retornar
  markGatewayMediaSend('document', targetJid, mappedLid);
  const sentMsg = await sock.sendMessage(targetJid, content);
  if (sentMsg?.key?.id) addBoundedSet(processedMsgIds, sentMsg.key.id, 1000);
  return sentMsg;
}

app.post('/send-media', async (req, res) => {
  const token = req.headers['apikey'] || req.headers['authorization']?.replace('Bearer ', '');
  if (!safeEqual(token, API_KEY)) return res.status(401).json({ error: 'Não autorizado' });
  if (shuttingDown) {
    return res.status(503).json({ status: 'error', error: 'Gateway reiniciando (deploy). Tente novamente em instantes.', retryable: true });
  }

  try {
    const { phone, remoteJid, unitId, mediaType, fileName, caption, dataBase64 } = req.body || {};
    const requestedUnitId = unitId ? String(unitId).trim() : null;
    if (!requestedUnitId || requestedUnitId === 'master') {
      return res.status(400).json({ status: 'error', error: 'Envio recusado: unitId da unidade é obrigatório.' });
    }
    if (mediaType !== 'document') {
      return res.status(400).json({ status: 'error', error: 'Tipo de mídia não suportado (somente PDF por enquanto).' });
    }
    const unitSession = sessions[requestedUnitId];
    if (!unitSession || unitSession.status !== 'connected' || !unitSession.sock) {
      return res.status(400).json({ status: 'error', error: `O WhatsApp da unidade (${unitSession?.name || requestedUnitId}) não está conectado no momento.`, unitId: requestedUnitId });
    }

    let cleanPhone = String(phone || '').replace(/\D/g, '');
    if (!cleanPhone.startsWith('55') && cleanPhone.length <= 11) cleanPhone = `55${cleanPhone}`;
    if (cleanPhone.length < 10) return res.status(400).json({ status: 'error', error: 'Telefone inválido.' });

    const b64 = String(dataBase64 || '').replace(/^data:.*?;base64,/i, '').replace(/[\r\n\s]+/g, '');
    if (!b64) return res.status(400).json({ status: 'error', error: 'Arquivo vazio.' });
    const buffer = Buffer.from(b64, 'base64');
    if (!buffer.length) return res.status(400).json({ status: 'error', error: 'Arquivo vazio.' });
    if (buffer.length > MAX_DOC_BYTES) return res.status(413).json({ status: 'error', error: 'Arquivo acima de 3 MB.' });
    if (buffer.subarray(0, 5).toString('latin1') !== '%PDF-') {
      return res.status(400).json({ status: 'error', error: 'O arquivo não é um PDF válido.' });
    }
    if ((pendingSendCount[requestedUnitId] || 0) >= MAX_SEND_QUEUE_PER_UNIT) {
      return res.status(429).json({ status: 'error', error: 'Fila de envio da unidade cheia. Tente novamente em instantes.', retryable: true });
    }

    const safeName = safeDocName(fileName);
    const cleanCaption = String(caption || '').trim().slice(0, 900);
    const requestId = crypto.randomUUID();
    const track = (rec) =>
      setBoundedMap(sendResults, requestId, { requestId, unitId: requestedUnitId, phone: cleanPhone, kind: 'document', at: new Date().toISOString(), ...rec }, 500);
    track({ status: 'queued' });
    let settle;
    const done = new Promise((resolve) => { settle = resolve; });
    const finish = (rec) => { track(rec); settle(rec); };

    enqueueUnitSend(requestedUnitId, async () => {
      try {
        const sock = sessions[requestedUnitId]?.sock;
        if (!sock || sessions[requestedUnitId]?.status !== 'connected') {
          finish({ status: 'failed', error: 'unit_disconnected_before_send' });
          return;
        }
        const candidates = getPhoneVariants(cleanPhone);
        let mappedLid = remoteJid && String(remoteJid).includes('@lid') ? String(remoteJid).trim() : null;
        if (!mappedLid) {
          for (const num of candidates) {
            if (phoneToLidMap.has(num)) { mappedLid = phoneToLidMap.get(num); break; }
          }
        }
        let targetJid = `${cleanPhone}@s.whatsapp.net`;
        let jidVerified = false;
        for (const num of candidates) {
          try {
            const [result] = await sock.onWhatsApp(num);
            if (result && result.exists && result.jid) { targetJid = result.jid; jidVerified = true; break; }
          } catch {}
        }
        const sent = await sendHumanizedDocument(requestedUnitId, targetJid, mappedLid, buffer, safeName, cleanCaption);
        logEvent({ status: 'outbound_document_ok', unitId: requestedUnitId, unitName: sessions[requestedUnitId]?.name, targetJid, jidVerified, bytes: buffer.length, msgId: sent?.key?.id || null });
        finish({ status: 'sent', msgId: sent?.key?.id || null, targetJid, jidVerified });
        return sent;
      } catch (err) {
        finish({ status: 'failed', error: err.message });
        throw err;
      }
    });

    const base = { unitIdUsed: requestedUnitId, unitName: unitSession.name, phone: cleanPhone, requestId, fileName: safeName };
    const rec = await Promise.race([done, sleep(45000).then(() => null)]);
    if (rec?.status === 'sent') return res.status(200).json({ status: 'sent', ...base, msgId: rec.msgId, jidVerified: rec.jidVerified });
    if (rec?.status === 'failed') return res.status(502).json({ status: 'error', ...base, error: rec.error });
    return res.status(200).json({ status: 'queued_humanized', ...base, delivery: 'pending' });
  } catch (err) {
    return res.status(500).json({ error: err.message });
  }
});

app.get('/send/status/:requestId', (req, res) => {
  const token = req.headers['apikey'] || req.headers['authorization']?.replace('Bearer ', '');
  if (!safeEqual(token, API_KEY)) return res.status(401).json({ error: 'Não autorizado' });
  const rec = sendResults.get(String(req.params.requestId || ''));
  if (!rec) return res.status(404).json({ status: 'unknown' });
  return res.json(rec);
});

const server = app.listen(PORT, '0.0.0.0', () => {
  console.log(`Servidor Multi-Unidades v10 MULT CRM rodando na porta ${PORT}`);
  restoreAllSessionsOnBoot().catch((e) => console.error('Erro no restore de sessões no boot:', e?.message));
});

server.on('error', (e) => {
  if (e.code === 'EADDRINUSE') {
    console.error(`Porta ${PORT} já está em uso, reiniciando bind...`);
    setTimeout(() => {
      server.close();
      server.listen(PORT, '0.0.0.0');
    }, 1000);
  } else {
    console.error('Erro no servidor HTTP:', e);
  }
});

// ───────────────────────────────────────────────────────────────────────────────────────────────
// v10: BLINDAGEM DE CICLO DE VIDA (deploy no Render, quedas e processos pendurados)
// ───────────────────────────────────────────────────────────────────────────────────────────────

// Evita keep-alive curto demais do Node derrubar requisições vindas do proxy do Render (502 intermitente)
server.keepAliveTimeout = 65000;
server.headersTimeout = 66000;

// Nenhum erro isolado derruba o processo (e, com ele, todas as sessões)
process.on('unhandledRejection', (reason) => {
  const msg = reason?.message || String(reason);
  console.error('[unhandledRejection]', msg);
  logEvent({ status: 'unhandled_rejection', error: String(msg).slice(0, 200) });
});
process.on('uncaughtException', (err) => {
  console.error('[uncaughtException]', err?.message || err);
  logEvent({ status: 'uncaught_exception', error: String(err?.message || err).slice(0, 200) });
});

// Backup periódico das sessões conectadas: um deploy perde no máximo alguns minutos de chaves (antes: até 45 min)
setInterval(() => {
  if (shuttingDown) return;
  for (const [unitId, s] of Object.entries(sessions)) {
    if (s?.status === 'connected' && s.authFolder) {
      executeLeanBackupToSupabase(unitId, s.authFolder).catch(() => {});
    }
  }
}, BACKUP_INTERVAL_MIN * 60 * 1000);

// Vigia: destrava unidades presas e religa quem ficou "disconnected" sem reconexão agendada
let watchdogTick = 0;
async function sessionWatchdog() {
  if (shuttingDown) return;
  watchdogTick++;
  const now = Date.now();

  for (const [unitId, s] of Object.entries(sessions)) {
    if (!s) continue;
    if (s.status === 'starting' && now - (s.startedAt || now) > 180000) {
      logEvent({ status: 'watchdog_restart_stuck_start', unitId, unitName: s.name });
      startUnitWhatsApp(unitId, s.name).catch(() => {});
    } else if (s.status === 'disconnected' && !s.reconnectTimer) {
      logEvent({ status: 'watchdog_reconnect', unitId, unitName: s.name });
      scheduleReconnect(unitId, s.name, s, null);
    } else if (s.status === 'connected' && s.health) {
      // v11: sessão conectada mas muda por muito tempo no horário comercial = possível "surda". Reinicia o socket (no máx. 1x por cooldown).
      const ev = evaluateSilence(s.health, s.status, now);
      if (ev.suspect && !s.health.suspectLogged) {
        s.health.suspectLogged = true;
        logEvent({ status: 'silent_session_suspect', unitId, unitName: s.name, silent_min: ev.silentMin, reason: ev.reason });
        console.warn(`[WATCHDOG] ${s.name}: ${ev.silentMin} min sem mensagem de cliente em conversa 1:1 (${ev.reason})`);
      } else if (!ev.suspect) {
        s.health.suspectLogged = false;
      }
      // v14: aviso por WhatsApp quando a unidade fica surda (só avisa; não bloqueia o vigia)
      deafAlertTick(unitId, s, now).catch(() => {});
      if (ev.restart && SILENCE_AUTO_RESTART && !(pendingSendCount[unitId] > 0)) {
        s.health.lastSilenceRestartAt = now;
        s.health.silenceRestarts++;
        logEvent({ status: 'watchdog_silence_restart', unitId, unitName: s.name, silent_min: ev.silentMin });
        console.warn(`[WATCHDOG] ${s.name}: reiniciando socket por silêncio (${ev.silentMin} min)`);
        s.status = 'disconnected'; // permite que startUnitWhatsApp substitua o socket atual
        startUnitWhatsApp(unitId, s.name).catch(() => {});
      }
    }
  }

  // ~6 min: unidade pareada (credenciais no disco) sem sessão em memória volta sozinha
  if (watchdogTick % 3 === 0) {
    try {
      const units = await fetchUnitsFromSupabase();
      for (const u of units) {
        if (sessions[u.id]) continue;
        if (fs.existsSync(path.join(`./auth_info_${u.id}`, 'creds.json'))) {
          logEvent({ status: 'watchdog_start_missing_session', unitId: u.id, unitName: u.name });
          startUnitWhatsApp(u.id, u.name).catch(() => {});
        }
      }
    } catch {}
  }
}
setInterval(() => { sessionWatchdog().catch(() => {}); }, 2 * 60 * 1000);

// Deploy do Render = SIGTERM. Termina os envios em andamento, SALVA as sessões na nuvem e sai SEM deslogar o WhatsApp.
async function gracefulShutdown(signal) {
  if (shuttingDown) return;
  shuttingDown = true;
  console.log(`[shutdown] ${signal}: finalizando envios e salvando sessões na nuvem...`);
  logEvent({ status: 'shutdown_started', signal });
  const hardExit = setTimeout(() => process.exit(0), 22000);
  try {
    for (const id of Object.keys(backupTimers)) {
      clearTimeout(backupTimers[id]);
      delete backupTimers[id];
    }
    for (const s of Object.values(sessions)) {
      if (s?.reconnectTimer) clearTimeout(s.reconnectTimer);
    }

    const t0 = Date.now();
    while (activeSends > 0 && Date.now() - t0 < 6000) await sleep(250);
    const t1 = Date.now();
    while (Object.values(backupInFlight).some(Boolean) && Date.now() - t1 < 8000) await sleep(200);

    const jobs = [];
    for (const [unitId, s] of Object.entries(sessions)) {
      // só salva quem está de fato conectado (uma sessão derrubada por outra instância não pode sobrescrever o backup mais novo)
      if (s?.status === 'connected' && s.authFolder) {
        jobs.push(executeLeanBackupToSupabase(unitId, s.authFolder, { timeoutMs: 8000 }));
      }
    }
    await Promise.allSettled(jobs);
    console.log(`[shutdown] backup final: ${lastBackupResult}`);
  } catch (err) {
    console.error('[shutdown] erro:', err?.message);
  }
  try { server.close(); } catch {}
  clearTimeout(hardExit);
  process.exit(0);
}
process.on('SIGTERM', () => { gracefulShutdown('SIGTERM'); });
process.on('SIGINT', () => { gracefulShutdown('SIGINT'); });
