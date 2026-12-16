import { Config } from './config.js';
import { ActiveTrade, SignalAlertEventType } from './types.js';

function escHtml(val: unknown): string {
  return String(val ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;');
}

function safePx(val: unknown, precision = 2): string {
  const n = Number(val);
  if (!Number.isFinite(n)) return '—';
  const digits = Math.max(2, Math.min(6, Number.isFinite(precision) ? precision : 2));
  return n.toLocaleString('en-US', { minimumFractionDigits: digits, maximumFractionDigits: digits });
}

function safeQty(val: unknown): string {
  const n = Number(val);
  if (!Number.isFinite(n)) return '0';
  return n.toFixed(4).replace(/\.?0+$/, '') || '0';
}

function safeMoney(val: unknown): string {
  const n = Number(val);
  if (!Number.isFinite(n)) return '$0.00';
  const sign = n >= 0 ? '+' : '-';
  return `${sign}$${Math.abs(n).toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
}

export function isTelegramConfigured(): boolean {
  return Boolean(Config.TELEGRAM_BOT_TOKEN && Config.TELEGRAM_CHAT_ID);
}

export async function sendTelegramMessage(htmlText: string): Promise<boolean> {
  if (!isTelegramConfigured()) return false;
  try {
    const url = `https://api.telegram.org/bot${Config.TELEGRAM_BOT_TOKEN}/sendMessage`;
    const resp = await fetch(url, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        chat_id: Config.TELEGRAM_CHAT_ID,
        text: htmlText,
        parse_mode: 'HTML',
        disable_web_page_preview: true,
      }),
      signal: AbortSignal.timeout(6000),
    });
    if (!resp.ok) {
      console.warn(`⚠️ Telegram send failed: HTTP ${resp.status}`);
      return false;
    }
    return true;
  } catch (err) {
    console.warn('⚠️ Telegram alert error:', err instanceof Error ? err.message : String(err));
    return false;
  }
}

export async function notifyTradeEvent(
  trade: ActiveTrade,
  eventType: SignalAlertEventType,
  triggerPrice: number,
  pricePrecision = 2,
): Promise<void> {
  if (!isTelegramConfigured()) return;

  const dirEmoji = trade.direction === 'BUY' ? '🟢' : '🔴';
  const asset = escHtml(trade.asset);
  const dir = escHtml(trade.direction);
  const source = escHtml(trade.source ?? '15M');
  const score = Number.isFinite(Number(trade.score)) ? Math.round(Number(trade.score)) : 0;
  const qty = safeQty(trade.entry_qty || trade.quantity);
  const entry = safePx(trade.entry, pricePrecision);
  const sl = safePx(trade.sl, pricePrecision);
  const tp1 = safePx(trade.tp1, pricePrecision);
  const tp2 = safePx(trade.tp2, pricePrecision);
  const tp3 = safePx(trade.tp3, pricePrecision);
  const trig = safePx(triggerPrice, pricePrecision);

  const istTime = new Date().toLocaleString('en-IN', {
    timeZone: 'Asia/Kolkata',
    day: '2-digit',
    month: 'short',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hour12: false,
  });

  let text = '';
  if (eventType === 'OPEN') {
    text = [
      `🚨 <b>ALPHABOT SIGNAL FIRED</b>`,
      `${dirEmoji} <b>${asset} · ${dir}</b> (${source})`,
      `📊 <b>Score:</b> ${score}/100 | <b>Regime:</b> ${escHtml(trade.regime)}`,
      `💰 <b>Entry:</b> <code>$${entry}</code>`,
      `📦 <b>Qty:</b> <code>${qty}</code> ($${safeQty(trade.notional_usd)})`,
      `🛑 <b>SL:</b> <code>$${sl}</code>`,
      `🎯 <b>TP1:</b> <code>$${tp1}</code> (50%)`,
      `🔒 <b>TP2:</b> <code>$${tp2}</code> (30%)`,
      `🏆 <b>TP3:</b> <code>$${tp3}</code> (20%)`,
      `🕒 <i>${escHtml(istTime)} IST</i>`,
    ].join('\n');
  } else if (eventType === 'TP1') {
    text = [
      `🎯 <b>TP1 HIT (50% Booked)</b>`,
      `${dirEmoji} <b>${asset} · ${dir}</b>`,
      `💵 <b>TP1 Price:</b> <code>$${tp1}</code> | <b>Entry:</b> <code>$${entry}</code>`,
      `💰 <b>Realized PnL:</b> <code>${safeMoney(trade.realized_pnl)}</code>`,
      `📦 <b>Remaining:</b> ${safeQty(trade.remaining_qty)} (50%) → TP2 <code>$${tp2}</code>`,
      `🕒 <i>${escHtml(istTime)} IST</i>`,
    ].join('\n');
  } else if (eventType === 'TP2') {
    text = [
      `🔒 <b>TP2 HIT (80% Booked)</b>`,
      `${dirEmoji} <b>${asset} · ${dir}</b>`,
      `💵 <b>TP2 Price:</b> <code>$${tp2}</code> | <b>Entry:</b> <code>$${entry}</code>`,
      `💰 <b>Realized PnL:</b> <code>${safeMoney(trade.realized_pnl)}</code>`,
      `📦 <b>Runner:</b> ${safeQty(trade.remaining_qty)} (20%) → TP3 <code>$${tp3}</code>`,
      `🕒 <i>${escHtml(istTime)} IST</i>`,
    ].join('\n');
  } else if (eventType === 'TP3') {
    text = [
      `🏆 <b>TP3 WON (100% Closed)</b>`,
      `${dirEmoji} <b>${asset} · ${dir}</b>`,
      `💵 <b>Exit Price:</b> <code>$${tp3}</code> | <b>Entry:</b> <code>$${entry}</code>`,
      `💰 <b>Net PnL:</b> <code>${safeMoney(trade.pnl ?? trade.realized_pnl)}</code>`,
      `🕒 <i>${escHtml(istTime)} IST</i>`,
    ].join('\n');
  } else if (eventType === 'SL') {
    text = [
      `🛑 <b>SL HIT (${escHtml(trade.exit_reason ?? 'SL')})</b>`,
      `${dirEmoji} <b>${asset} · ${dir}</b>`,
      `💵 <b>SL Price:</b> <code>$${sl}</code> | <b>Entry:</b> <code>$${entry}</code>`,
      `💰 <b>Net PnL:</b> <code>${safeMoney(trade.pnl ?? trade.realized_pnl)}</code>`,
      `🕒 <i>${escHtml(istTime)} IST</i>`,
    ].join('\n');
  } else {
    text = [
      `📌 <b>TRADE CLOSED (${escHtml(trade.exit_reason ?? 'Closed')})</b>`,
      `${dirEmoji} <b>${asset} · ${dir}</b>`,
      `💵 <b>Exit Price:</b> <code>$${trig}</code> | <b>Entry:</b> <code>$${entry}</code>`,
      `💰 <b>Net PnL:</b> <code>${safeMoney(trade.pnl ?? trade.realized_pnl)}</code>`,
      `🕒 <i>${escHtml(istTime)} IST</i>`,
    ].join('\n');
  }

  await sendTelegramMessage(text);
}
