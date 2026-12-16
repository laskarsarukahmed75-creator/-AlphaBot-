import { Config } from './config.js';
import { getIstSession } from './indicators.js';
import { AlphaBotOrchestrator } from './orchestrator.js';
import { AssetSymbol } from './types.js';

function esc(val: unknown): string {
  return String(val ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

export interface DashboardViewer {
  email: string;
  role: 'admin' | 'subscriber';
  subscriptionExpiresAt?: number;
}

function toFinite(val: unknown): number | null {
  if (typeof val === 'number') return Number.isFinite(val) ? val : null;
  if (typeof val === 'string' && val.trim() !== '') {
    const n = Number(val);
    return Number.isFinite(n) ? n : null;
  }
  return null;
}

function fmtMoney(n: unknown): string {
  const v = toFinite(n);
  if (v === null) return '0.00';
  return v.toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
}

function fmtAssetPrice(n: unknown, pricePrecision = 2): string {
  const v = toFinite(n);
  if (v === null) return '—';
  const p = toFinite(pricePrecision) ?? 2;
  const digits = Math.max(2, Math.min(6, Math.trunc(p)));
  return v.toLocaleString('en-US', { minimumFractionDigits: digits, maximumFractionDigits: digits });
}

function fmtUsdPrice(n: unknown, pricePrecision = 2): string {
  const s = fmtAssetPrice(n, pricePrecision);
  return s === '—' ? '—' : `$${s}`;
}

function fmtFixed(n: unknown, digits = 2, fallback = '0.00'): string {
  const v = toFinite(n);
  if (v === null) return fallback;
  return v.toFixed(digits);
}

function fmtLocaleNum(n: unknown, minDigits = 1, maxDigits = 1, fallback = '0.0'): string {
  const v = toFinite(n);
  if (v === null) return fallback;
  return v.toLocaleString('en-US', { minimumFractionDigits: minDigits, maximumFractionDigits: maxDigits });
}

function fmtQty(q: unknown, precision = 3): string {
  const v = toFinite(q);
  if (v === null) return '0';
  const p = toFinite(precision) ?? 3;
  const digits = Math.max(0, Math.min(6, Math.trunc(p)));
  return v.toFixed(digits).replace(/\.?0+$/, (m) => (m.startsWith('.') ? '' : m)) || '0';
}

function baseAssetName(symbol: string): string {
  const upper = String(symbol ?? '').toUpperCase();
  if (upper.endsWith('USDT') && upper.length > 4) return upper.slice(0, -4);
  if (upper.endsWith('USDC') && upper.length > 4) return upper.slice(0, -4);
  if (upper.endsWith('USD') && upper.length > 3) return upper.slice(0, -3);
  return upper || 'ASSET';
}

function getAssetPalette(symbol: string): { tint: string; glow: string } {
  const upper = String(symbol ?? '').toUpperCase();
  const known: Record<string, { tint: string; glow: string }> = {
    BTCUSDT: { tint: 'rgba(247,147,26,.10)', glow: 'linear-gradient(135deg,#f7931a,#ffb84d)' },
    ETHUSDT: { tint: 'rgba(98,126,234,.10)', glow: 'linear-gradient(135deg,#627eea,#8b9dff)' },
    SOLUSDT: { tint: 'rgba(153,69,255,.10)', glow: 'linear-gradient(135deg,#9945ff,#14f195)' },
    BNBUSDT: { tint: 'rgba(243,186,47,.10)', glow: 'linear-gradient(135deg,#f3ba2f,#ffd54f)' },
    XRPUSDT: { tint: 'rgba(0,170,228,.10)', glow: 'linear-gradient(135deg,#00aae4,#56ccf2)' },
  };
  if (known[upper]) return known[upper];
  const extras = [
    { tint: 'rgba(0,212,255,.10)', glow: 'linear-gradient(135deg,#00d4ff,#38bdf8)' },
    { tint: 'rgba(16,185,129,.10)', glow: 'linear-gradient(135deg,#10b981,#34d399)' },
    { tint: 'rgba(244,63,94,.10)', glow: 'linear-gradient(135deg,#f43f5e,#fb7185)' },
    { tint: 'rgba(234,179,8,.10)', glow: 'linear-gradient(135deg,#eab308,#fde047)' },
    { tint: 'rgba(168,85,247,.10)', glow: 'linear-gradient(135deg,#a855f7,#c084fc)' },
  ];
  let hash = 0;
  for (let i = 0; i < upper.length; i++) hash = (hash * 31 + upper.charCodeAt(i)) >>> 0;
  return extras[hash % extras.length];
}

function fmtIstAndUtc(unixSec: unknown): { ist: string; utc: string } {
  const n = toFinite(unixSec);
  const safeSec = n !== null && n > 0 ? n : Math.floor(Date.now() / 1000);
  const d = new Date(safeSec * 1000);
  const utc = `${d.toISOString().replace('T', ' ').slice(5, 19)} UTC`;
  const ist = `${d.toLocaleString('en-IN', {
    timeZone: 'Asia/Kolkata',
    day: '2-digit',
    month: 'short',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hour12: false,
  })} IST`;
  return { ist, utc };
}

function fmtSignedMoney(n: unknown): string {
  const v = toFinite(n) ?? 0;
  const sign = v >= 0 ? '+' : '-';
  return `${sign}$${fmtMoney(Math.abs(v))}`;
}

function ctlForm(action: string, label: string, extra?: Record<string, string | number>, kind = 'primary'): string {
  const hidden = Object.entries(extra ?? {})
    .map(([k, v]) => `<input type='hidden' name='${esc(k)}' value='${esc(v)}'>`)
    .join('');
  const tokenField = Config.DASHBOARD_TOKEN
    ? `<input type='password' name='token' placeholder='••••' class='tok-input'>`
    : '';
  return (
    `<form method='post' action='${esc(action)}' class='ctl-form'>${hidden}` +
    tokenField +
    `<button class='btn-ctl btn-${esc(kind)}' type='submit'>${esc(label)}</button></form>`
  );
}

function sparklineSvg(orch: AlphaBotOrchestrator, asset: AssetSymbol): string {
  const candles = orch.candles?.[900]?.[asset] ?? [];
  if (!candles || candles.length < 5) return '';
  const recent = candles.slice(-24);
  const prices = recent.map((c) => toFinite(c?.close)).filter((p): p is number => p !== null);
  if (prices.length < 5) return '';
  const pMin = Math.min(...prices);
  const pMax = Math.max(...prices);
  const pRange = pMax - pMin || 1.0;
  const w = 220.0;
  const h = 42.0;
  const pts = prices.map((p, i) => {
    const x = (i / Math.max(prices.length - 1, 1)) * w;
    const y = h - ((p - pMin) / pRange) * (h - 4) - 2;
    return `${x.toFixed(1)},${y.toFixed(1)}`;
  });
  const rising = prices[prices.length - 1] >= prices[0];
  const color = rising ? '#00e676' : '#ff3b5c';
  const glow = rising ? 'rgba(0,230,118,.35)' : 'rgba(255,59,92,.35)';
  return (
    `<svg class="spark" viewBox="0 0 ${Math.trunc(w)} ${Math.trunc(h)}" ` +
    `preserveAspectRatio="none" style="filter:drop-shadow(0 0 6px ${glow})">` +
    `<polyline fill="none" stroke="${color}" stroke-width="1.8" ` +
    `stroke-linejoin="round" stroke-linecap="round" points="${pts.join(' ')}"/></svg>`
  );
}

export function renderDashboardHtml(orch: AlphaBotOrchestrator, viewer?: DashboardViewer): string {
  const isAdmin = !viewer || viewer.role === 'admin';
  const mem = orch.store?.memory ?? {
    accepted_signals_count: 0,
    rejected_signals_count: 0,
    total_wins: 0,
    total_losses: 0,
    total_trades_closed: 0,
    total_pnl: 0,
    gross_profit: 0,
    gross_loss: 0,
  };
  const nowSec = Math.floor(Date.now() / 1000);
  const sessionUptime = Math.max(0, nowSec - (toFinite(orch.startTime) ?? nowSec));
  const sh = Math.floor(sessionUptime / 3600);
  const sm = Math.floor((sessionUptime % 3600) / 60);
  const uptimeStr = `${sh}h ${sm}m`;

  const acceptedCnt = toFinite(mem.accepted_signals_count) ?? 0;
  const rejectedCnt = toFinite(mem.rejected_signals_count) ?? 0;
  const wins = toFinite(mem.total_wins) ?? 0;
  const losses = toFinite(mem.total_losses) ?? 0;
  const closedTotal = Math.max(toFinite(mem.total_trades_closed) ?? 0, wins + losses);
  const winPct = closedTotal > 0 ? (wins / closedTotal) * 100.0 : 0.0;
  const lossPct = closedTotal > 0 ? (losses / closedTotal) * 100.0 : 0.0;
  const totalPnl = toFinite(mem.total_pnl) ?? 0;
  const grossProfit = toFinite(mem.gross_profit) ?? 0;
  const grossLoss = Math.abs(toFinite(mem.gross_loss) ?? 0);
  const autopsyHtml = orch.autopsy ? orch.autopsy.renderHtml() : '';

  const session = getIstSession();
  const [mcbActive, mcbMin] = orch.isMcbTripped();
  const [dailyActive, dailyMin] = orch.isDailyCbActive();
  const [weeklyActive, weeklyMin] = orch.isWeeklyCbActive();
  const fgVal = orch.fearGreed ?? 'N/A';

  const activeTradesArr = Array.from(orch.store?.activeTrades?.values() ?? []);
  const activeCount = activeTradesArr.length;
  const activeAssets = new Set(activeTradesArr.map((t) => t.asset));

  const pendingArr = Array.from(orch.store?.pendingSignals?.values() ?? []);
  const pendingCount = pendingArr.length;
  const pendingAssets = new Set(pendingArr.map((p) => p.asset));

  const cbTripped = mcbActive || dailyActive || weeklyActive;
  const resetForm = isAdmin ? ctlForm('/reset_mcb', '↺ Reset', undefined, 'warning') : '';
  const cbStatus = mcbActive
    ? `<span class='pill pill-bad'>🔴 MCB · ${mcbMin}m</span> ${resetForm}`
    : dailyActive
      ? `<span class='pill pill-bad'>🔴 Daily CB · ${dailyMin}m</span> ${resetForm}`
      : weeklyActive
        ? `<span class='pill pill-bad'>🔴 Weekly CB · ${weeklyMin}m</span> ${resetForm}`
        : "<span class='pill pill-ok'>🟢 CB Normal</span>";

  const activeAssetList = Config.ASSETS ?? [];
  let nonZeroCvdAssets = 0;
  const assetCardsHtml = activeAssetList.map((a) => {
    const st = orch.assetState?.[a] ?? {
      price: undefined,
      cvd: 0,
      funding_rate: 0,
      ob_imbalance: 1.0,
      rsi: 50,
      adx: 20,
      absorption_score: 0,
      absorption_dir: '',
      trend: 'NEUTRAL',
      htf_trend: 'NEUTRAL',
      oi_quadrant: '⚪ Neutral',
    };
    const prec = orch.getSymbolPrecision(a) ?? { pricePrecision: 2, quantityPrecision: 3 };
    const pal = getAssetPalette(a);
    const priceNum = toFinite(st.price);
    const priceDisplay = priceNum !== null && priceNum > 0 ? fmtUsdPrice(priceNum, prec.pricePrecision) : '—';
    const cvdVal = toFinite(st.cvd) ?? 0;
    if (Math.abs(cvdVal) > 0) nonZeroCvdAssets += 1;
    const frPct = (toFinite(st.funding_rate) ?? 0) * 100.0;
    const obRat = toFinite(st.ob_imbalance) ?? 1.0;
    const rsiVal = toFinite(st.rsi) ?? 50.0;
    const adxVal = toFinite(st.adx) ?? 20.0;
    const absScore = toFinite(st.absorption_score) ?? 0;
    const absDir = String(st.absorption_dir || '').toUpperCase();
    const t15Txt = st.trend || 'NEUTRAL';
    const t1hTxt = st.htf_trend || 'NEUTRAL';
    const oiQ = st.oi_quadrant || '⚪ Neutral';

    const t15Cls = t15Txt === 'BULLISH' ? 'badge badge-bull' : t15Txt === 'BEARISH' ? 'badge badge-bear' : 'badge badge-neutral';
    const t1hCls = t1hTxt === 'BULLISH' ? 'badge badge-bull' : t1hTxt === 'BEARISH' ? 'badge badge-bear' : 'badge badge-neutral';
    const t15Ico = t15Txt === 'BULLISH' ? '↗' : t15Txt === 'BEARISH' ? '↘' : '•';
    const t1hIco = t1hTxt === 'BULLISH' ? '↗' : t1hTxt === 'BEARISH' ? '↘' : '•';
    const cvdCls = cvdVal >= 0 ? 'mono up' : 'mono down';
    const cvdArrow = cvdVal >= 0 ? '↗' : '↘';

    let bidPct = obRat > 0 ? (obRat / (1.0 + obRat)) * 100.0 : 50.0;
    bidPct = Math.max(5.0, Math.min(95.0, bidPct));
    const askPct = 100.0 - bidPct;

    const absFill = Math.max(0, Math.min(100, absScore));
    const absBarCls = absDir === 'BUY' ? 'abs-buy' : absDir === 'SELL' ? 'abs-sell' : 'abs-neutral';
    const absLabel = `${absScore} · ${absDir || 'N/A'}`;

    const footerHtml = activeAssets.has(a)
      ? "<div class='asset-foot foot-active'>⚡ SIGNAL ACTIVE</div>"
      : pendingAssets.has(a)
        ? "<div class='asset-foot foot-wait'>⏳ VERIFYING 5m…</div>"
        : "<div class='asset-foot foot-quiet'>💤 QUIET</div>";

    const sparkSvg = sparklineSvg(orch, a);

    return `
      <div class="asset-card" style="--tint:${pal.tint}">
        <div class="asset-head">
          <div class="asset-sym-wrap">
            <span class="asset-sym-dot" style="background:${pal.glow}"></span>
            <span class="asset-sym">${esc(Config.DISPLAY_NAMES[a] ?? a)}</span>
          </div>
          <span class="asset-price">${priceDisplay}</span>
        </div>
        ${sparkSvg}
        <div class="asset-body">
          <div class="asset-row">
            <span class="ar-lbl">15m Trend</span>
            <span class="${t15Cls}">${t15Ico} ${esc(t15Txt)}</span>
          </div>
          <div class="asset-row">
            <span class="ar-lbl">1h Trend</span>
            <span class="${t1hCls}">${t1hIco} ${esc(t1hTxt)}</span>
          </div>
          <div class="asset-row">
            <span class="ar-lbl">OI Flow</span>
            <span class="badge badge-neutral">${esc(oiQ)}</span>
          </div>
          <div class="asset-row">
            <span class="ar-lbl">Funding</span>
            <b class="mono">${frPct >= 0 ? '+' : ''}${fmtFixed(frPct, 4)}%</b>
          </div>
          <div class="asset-row">
            <span class="ar-lbl">OrderBook</span>
            <div class="ob-wrap">
              <span class="mono">${fmtFixed(obRat, 2)}×</span>
              <div class="ob-bar" title="Bid ${fmtFixed(bidPct, 0)}% / Ask ${fmtFixed(askPct, 0)}%">
                <div class="ob-bid" style="width:${fmtFixed(bidPct, 1)}%"></div>
                <div class="ob-ask" style="width:${fmtFixed(askPct, 1)}%"></div>
              </div>
            </div>
          </div>
          <div class="asset-row">
            <span class="ar-lbl">RSI / ADX</span>
            <b class="mono">${fmtFixed(rsiVal, 1)} / ${fmtFixed(adxVal, 1)}</b>
          </div>
          <div class="asset-row">
            <span class="ar-lbl">CVD</span>
            <b class="${cvdCls}">${cvdArrow} ${cvdVal >= 0 ? '+' : ''}${fmtLocaleNum(cvdVal, 1, 1, '0.0')}</b>
          </div>
          <div class="asset-row">
            <span class="ar-lbl">Absorption</span>
            <div class="abs-wrap">
              <div class="abs-bar">
                <div class="abs-fill ${absBarCls}" style="width:${absFill}%"></div>
              </div>
              <span class="mono abs-lbl">${esc(absLabel)}</span>
            </div>
          </div>
        </div>
        ${footerHtml}
      </div>`;
  }).join('');

  const pendingRows =
    (pendingArr ?? [])
      .map((p) => {
        const dirCls = p.direction === 'BUY' ? 'up' : 'down';
        return (
          `<tr>` +
          `<td><b>${esc(p.asset)}</b></td>` +
          `<td><span class='${dirCls} mono'>${esc(p.direction)}</span></td>` +
          `<td class='mono'>${fmtUsdPrice(p.entry)}</td>` +
          `<td class='mono'><b>${toFinite(p.score) ?? 0}</b></td>` +
          `<td>${esc(p.confidence ?? '—')}</td>` +
          `<td><span class='pill pill-warn'>⏳ Waiting 5m + OB…</span></td>` +
          `</tr>`
        );
      })
      .join('') ||
    "<tr><td colspan='6'><div class='empty-state'><div class='empty-ico'>⏳</div><div class='empty-title'>No signals waiting</div><div class='empty-sub'>5m verification queue is empty</div></div></td></tr>";

  const activeRows =
    (activeTradesArr ?? [])
      .map((trade) => {
        const sym = trade.asset as AssetSymbol;
        const prec = orch.getSymbolPrecision(sym) ?? { pricePrecision: 2, quantityPrecision: 3 };
        const entryVal = toFinite(trade.entry);
        const curr = toFinite(orch.assetState?.[sym]?.price) ?? entryVal;
        const rawMove = entryVal !== null && curr !== null ? (trade.direction === 'BUY' ? curr - entryVal : entryVal - curr) : 0;
        const qty = (toFinite(trade.quantity) ?? 0) > 0 ? Number(trade.quantity) : 1;
        const entryQty = (toFinite(trade.entry_qty) ?? 0) > 0 ? Number(trade.entry_qty) : qty;
        const remFrac = toFinite(trade.remaining_fraction) ?? 1.0;
        const remQty = toFinite(trade.remaining_qty) ?? entryQty * remFrac;
        const notionalUsd =
          (toFinite(trade.notional_usd) ?? 0) > 0
            ? Number(trade.notional_usd)
            : entryQty * (entryVal ?? 0);
        const remPct = Math.round(remFrac * 100);
        const baseCoin = baseAssetName(trade.asset);

        const pnl = rawMove * qty * remFrac;
        const pnlPct = entryVal ? (rawMove / entryVal) * 100.0 : 0.0;
        const pnlCls = pnl >= 0 ? 'up' : 'down';
        const pnlArrow = pnl >= 0 ? '▲' : '▼';
        const dirCls = trade.direction === 'BUY' ? 'up' : 'down';

        const [tpStatus, rowStage] = trade.tp2_hit
          ? ["<span class='pill pill-ok'>🔒 TP2 Booked (80%) · 20% → TP3</span>", 'stage-tp2']
          : trade.tp1_hit
            ? ["<span class='pill pill-warn'>🛡️ TP1 Booked (50%) · 50% Open</span>", 'stage-tp1']
            : ["<span class='pill pill-accent'>⏳ Waiting TP1</span>", 'stage-open'];

        const btn = isAdmin
          ? ctlForm('/close_trade', '× Close', { id: trade.id }, 'danger')
          : "<span class='pill pill-muted'>🔒 Read-Only</span>";
        return (
          `<tr class='${rowStage}'>` +
          `<td class='mono'>#${esc(trade.id)}</td>` +
          `<td><b>${esc(trade.asset)}</b></td>` +
          `<td class='${dirCls} mono'><b>${esc(trade.direction)}</b></td>` +
          `<td class='mono qty-cell'>` +
          `<div><b>${esc(fmtQty(entryQty, prec.quantityPrecision))} ${esc(baseCoin)}</b> <span class='dim'>($${fmtMoney(notionalUsd)})</span></div>` +
          `<div class='qty-rem'>Rem: ${esc(fmtQty(remQty, prec.quantityPrecision + 1))} ${esc(baseCoin)} (${remPct}%)</div>` +
          `</td>` +
          `<td class='mono'>${fmtUsdPrice(trade.entry, prec.pricePrecision)}</td>` +
          `<td class='mono'>${fmtUsdPrice(curr, prec.pricePrecision)}</td>` +
          `<td class='mono'>${fmtUsdPrice(trade.sl, prec.pricePrecision)}</td>` +
          `<td class='mono tp-cell'><span class='tp-num'>${fmtUsdPrice(trade.tp1, prec.pricePrecision)}</span> <span class='tp-sep'>/</span> ` +
          `<span class='tp-num'>${fmtUsdPrice(trade.tp2, prec.pricePrecision)}</span> <span class='tp-sep'>/</span> ` +
          `<span class='tp-num'>${fmtUsdPrice(trade.tp3, prec.pricePrecision)}</span></td>` +
          `<td>${tpStatus}</td>` +
          `<td class='${pnlCls} mono'><b>${pnlArrow} ${fmtSignedMoney(pnl)}</b>` +
          `<span class='pnl-pct'>(${pnlPct >= 0 ? '+' : ''}${fmtFixed(pnlPct, 2)}%)</span></td>` +
          `<td>${btn}</td></tr>`
        );
      })
      .join('') ||
    "<tr><td colspan='11'><div class='empty-state'><div class='empty-ico'>🛌</div><div class='empty-title'>No active trades</div><div class='empty-sub'>Waiting for next signal…</div></div></td></tr>";

  const signalFeedRows =
    (orch.store?.signalFeed ?? [])
      .slice(0, 15)
      .map((sig) => {
        const pxDigits = toFinite(sig.price_precision) ?? orch.getSymbolPrecision(sig.asset)?.pricePrecision ?? 2;
        const ts = fmtIstAndUtc(sig.fired_at);
        const dirBadge =
          sig.direction === 'BUY'
            ? "<span class='badge badge-bull mono'>↗ BUY</span>"
            : "<span class='badge badge-bear mono'>↘ SELL</span>";
        const srcBadge =
          sig.source === 'FAST'
            ? "<span class='pill pill-extreme'>⚡ FAST</span>"
            : `<span class='pill pill-muted'>⏱ ${esc(sig.source || '15M')}</span>`;
        const statusBadge =
          sig.status === 'LIVE ACTIVE'
            ? "<span class='pill pill-accent sig-live'>⚡ LIVE ACTIVE</span>"
            : sig.status === 'TP1 HIT'
              ? "<span class='pill pill-warn'>🎯 TP1 HIT</span>"
              : sig.status === 'TP2 HIT'
                ? "<span class='pill pill-ok'>🔒 TP2 HIT</span>"
                : sig.status === 'TP3 WON'
                  ? "<span class='pill pill-ok'>🏆 TP3 WON</span>"
                  : sig.status === 'SL HIT'
                    ? "<span class='pill pill-bad'>🛑 SL HIT</span>"
                    : "<span class='pill pill-muted'>📌 CLOSED</span>";
        const rowCls =
          sig.status === 'LIVE ACTIVE'
            ? 'stage-open'
            : sig.status === 'TP1 HIT'
              ? 'stage-tp1'
              : sig.status === 'TP2 HIT' || sig.status === 'TP3 WON'
                ? 'stage-tp2'
                : 'stage-sl';

        return (
          `<tr class='${rowCls}'>` +
          `<td class='mono ts-cell'><div><b>${esc(ts.ist)}</b></div><div class='dim ts-utc'>${esc(ts.utc)}</div></td>` +
          `<td><b>${esc(sig.asset)}</b></td>` +
          `<td>${dirBadge}</td>` +
          `<td>${srcBadge}</td>` +
          `<td class='mono'><b>${toFinite(sig.score) ?? 0}</b></td>` +
          `<td class='mono'>${fmtUsdPrice(sig.entry, pxDigits)}</td>` +
          `<td class='mono'>${fmtUsdPrice(sig.sl, pxDigits)}</td>` +
          `<td class='mono tp-cell'><span class='tp-num'>${fmtUsdPrice(sig.tp1, pxDigits)}</span> <span class='tp-sep'>/</span> ` +
          `<span class='tp-num'>${fmtUsdPrice(sig.tp2, pxDigits)}</span> <span class='tp-sep'>/</span> ` +
          `<span class='tp-num'>${fmtUsdPrice(sig.tp3, pxDigits)}</span></td>` +
          `<td>${statusBadge}</td>` +
          `</tr>`
        );
      })
      .join('') ||
    "<tr><td colspan='9'><div class='empty-state'><div class='empty-ico'>📡</div><div class='empty-title'>No fired signals yet</div><div class='empty-sub'>Latest 15 live signals will persist &amp; appear here</div></div></td></tr>";

  const obsRows =
    (orch.store?.observations ?? [])
      .slice(0, 15)
      .map((obs) => {
        const stRaw = obs.status || 'NO SETUP';
        const stPill =
          stRaw === 'REJECTED'
            ? `<span class='pill pill-bad'>× ${esc(stRaw)}</span>`
            : stRaw === 'NO SETUP' || stRaw === 'WATCH'
              ? `<span class='pill pill-muted'>${esc(stRaw)}</span>`
              : stRaw === 'VALID'
                ? `<span class='pill pill-ok'>✓ ${esc(stRaw)}</span>`
                : stRaw === 'HIGH'
                  ? `<span class='pill pill-accent'>⚡ ${esc(stRaw)}</span>`
                  : stRaw === 'EXTREME'
                    ? `<span class='pill pill-extreme'>🔥 ${esc(stRaw)}</span>`
                    : `<span class='pill pill-muted'>${esc(stRaw)}</span>`;
        return (
          `<tr>` +
          `<td><b>${esc(obs.asset)}</b></td>` +
          `<td class='mono dim'>${esc(obs.time ?? '—')}</td>` +
          `<td class='mono'>${fmtUsdPrice(obs.price)}</td>` +
          `<td>${esc(obs.direction ?? '—')}</td>` +
          `<td class='mono'><b>${toFinite(obs.score) ?? 0}</b></td>` +
          `<td>${stPill}</td>` +
          `<td class='reason-cell'>${esc(String(obs.reason ?? '').slice(0, 95))}</td>` +
          `</tr>`
        );
      })
      .join('') ||
    "<tr><td colspan='7'><div class='empty-state'><div class='empty-ico'>📡</div><div class='empty-title'>Waiting for next 15m close</div><div class='empty-sub'>Signal evaluations will appear here</div></div></td></tr>";

  const radar = (orch.radar() ?? {}) as Record<
    string,
    {
      scan?: Record<string, { range_atr?: number; vol_ratio?: number; thrust_atr?: number }>;
      active?: { direction: string; kind: string; stage: string; strength: number; age_min: number } | null;
      note?: { text: string } | null;
    }
  >;

  const radarRows = activeAssetList.map((aSym) => {
    const rr = radar[aSym] ?? {};
    const s5 = rr.scan?.['5m'] ?? {};
    const s15 = rr.scan?.['15m'] ?? {};
    const act = rr.active;
    const note = rr.note;
    const actTxt = act ? `${act.direction} ${act.kind} [${act.stage}] str ${act.strength} (${act.age_min}m)` : '-';
    const noteTxt = note ? esc(note.text) : '-';
    return (
      `<tr>` +
      `<td><b>${esc(aSym)}</b></td>` +
      `<td class='mono'>${esc(s5.range_atr ?? '-')} / ${esc(s5.vol_ratio ?? '-')}×</td>` +
      `<td class='mono'>${esc(s15.range_atr ?? '-')} / ${esc(s15.vol_ratio ?? '-')}×</td>` +
      `<td class='mono'>${esc(s15.thrust_atr ?? '-')}</td>` +
      `<td>${esc(actTxt)}</td>` +
      `<td class='reason-cell'>${noteTxt}</td>` +
      `</tr>`
    );
  }).join('');

  const p15 = Config.IMPULSE_PARAMS[900];
  const p5 = Config.IMPULSE_PARAMS[300];
  const fun = orch.store?.getRejectionFunnel(24) ?? { gates: [], reasons: [] };
  const gateRows =
    (fun.gates ?? [])
      .map((g) => `<tr><td class='reason-cell'>${esc(g.gate)}</td><td class='mono'>${g.count}</td></tr>`)
      .join('') || "<tr><td colspan='2' class='dim'>No data yet</td></tr>";
  const reasonRows =
    (fun.reasons ?? [])
      .map((r) => `<tr><td class='reason-cell'>${esc(r.reason)}</td><td class='mono'>${r.count}</td></tr>`)
      .join('') || "<tr><td colspan='2' class='dim'>No data yet</td></tr>";

  const pnlCls = totalPnl >= 0 ? 'up' : 'down';
  const pnlArrow = totalPnl >= 0 ? '▲' : '▼';
  const pnlGlowCls = totalPnl >= 0 ? 'kpi-glow-up' : 'kpi-glow-down';
  const ratioSum = winPct + lossPct;
  const winBarW = ratioSum > 0 ? (winPct / ratioSum) * 100.0 : 50.0;
  const lossBarW = ratioSum > 0 ? (lossPct / ratioSum) * 100.0 : 50.0;
  const cvdBadgeCls = nonZeroCvdAssets > 0 ? 'pill-ok' : 'pill-warn';
  const cvdBadgeTxt = `📊 CVD Active: ${nonZeroCvdAssets}/${activeAssetList.length}`;
  const safeOwner = esc(Config.OWNER_NAME);
  const hdrCbCls = cbTripped ? 'cb-tripped' : '';
  const stream = orch.getStreamStatus();
  const streamProviderLabel = esc(stream.provider.toUpperCase());
  const streamBadgeHtml =
    stream.mode === '1S_WS_LIVE'
      ? `<span class="pill pill-ok">📡 ${streamProviderLabel} • 1S WS LIVE</span>`
      : `<span class="pill pill-warn">📡 ${streamProviderLabel} • REST FALLBACK</span>`;

  const roleChipHtml = viewer
    ? viewer.role === 'admin'
      ? `<span class="pill pill-extreme">👑 ADMIN · ${esc(viewer.email)}</span>`
      : `<span class="pill pill-accent">💎 PRO · ${esc(viewer.email)}${viewer.subscriptionExpiresAt ? ` · Exp ${new Date(viewer.subscriptionExpiresAt * 1000).toLocaleDateString('en-IN', { day: '2-digit', month: 'short' })}` : ''}</span>`
    : '';
  const logoutBtnHtml = viewer
    ? `<form method="post" action="/logout" style="display:inline;margin:0"><button type="submit" class="btn-ctl btn-warning">Logout</button></form>`
    : '';
  const adminLinksHtml = isAdmin
    ? `<a href="/backtest?symbol=${esc(activeAssetList[0] ?? 'BTCUSDT')}&days=180" target="_blank">🧪 Backtest ${esc(baseAssetName(activeAssetList[0] ?? 'BTCUSDT'))} 180d</a><a href="/backtest/result" target="_blank">📈 Result</a>`
    : '';

  return `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>AlphaBot v11.0 PRO · ${safeOwner}</title>
<meta name="description" content="AI Command Deck for crypto market analysis, impulse momentum radar, Smart SL planning, 3-tier scale-out tracking, and strategy backtesting.">
<meta property="og:title" content="AlphaBot v11.0 PRO">
<meta property="og:description" content="AI Command Deck for crypto market analysis, impulse momentum radar, Smart SL planning, 3-tier scale-out tracking, and strategy backtesting.">
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&family=JetBrains+Mono:wght@400;500;600;700&display=swap" rel="stylesheet">
<style>
:root {
  --bg-deep:#0a0e1a; --bg-card:#111827; --bg-card-2:#0d1523; --bg-elev:#1a2235;
  --border:#1f2a3d; --border-hi:#2f3d54;
  --accent:#00d4ff; --accent-2:#7c3aed; --accent-dim:rgba(0,212,255,.12);
  --success:#00e676; --success-dim:rgba(0,230,118,.12);
  --danger:#ff3b5c; --danger-dim:rgba(255,59,92,.12);
  --warning:#ffb800; --warning-dim:rgba(255,184,0,.12);
  --extreme:#a855f7; --extreme-dim:rgba(168,85,247,.12);
  --text:#e8eef5; --muted:#8b95a7; --dim:#5a6577;
  --mono:'JetBrains Mono','SF Mono','Courier New',monospace;
  --sans:'Inter','SF Pro Display','Segoe UI',system-ui,-apple-system,sans-serif;
  --sp1:4px; --sp2:8px; --sp3:12px; --sp4:16px; --sp5:24px;
  --r-sm:6px; --r:12px; --r-lg:16px;
  --sh-sm:0 1px 2px rgba(0,0,0,.35);
  --sh-md:0 8px 24px rgba(0,0,0,.35),0 1px 2px rgba(0,0,0,.5),inset 0 1px 0 rgba(255,255,255,.03);
  --sh-lg:0 20px 48px rgba(0,0,0,.5),0 8px 16px rgba(0,0,0,.4),inset 0 1px 0 rgba(255,255,255,.04);
  --ease:cubic-bezier(.4,0,.2,1);
  --foot-bg: linear-gradient(180deg, rgba(0,212,255,.08) 0%, rgba(0,212,255,.02) 100%);
  --foot-border: 1px solid rgba(0,212,255,.25);
  --foot-glow: 0 4px 24px rgba(0,212,255,.08), inset 0 1px 0 rgba(255,255,255,.03);
  --foot-topline: linear-gradient(90deg, transparent, #00d4ff 20%, #7c3aed 80%, transparent);
  --foot-blur: blur(12px);
}
* { box-sizing:border-box; }
html, body { margin:0; padding:0; }
body {
  font-family:var(--sans);
  background:radial-gradient(ellipse at top,#0d1626 0%,#0a0e1a 45%,#050710 100%);
  background-attachment:fixed;
  color:var(--text);
  min-height:100vh;
  padding:16px 16px 32px;
  font-size:14px;
  line-height:1.5;
  -webkit-font-smoothing:antialiased;
}
.mono { font-family:var(--mono); font-variant-numeric:tabular-nums; }
.up { color:var(--success); }
.down { color:var(--danger); }
.dim { color:var(--dim); }
b { font-weight:700; }

.cmd-header {
  background:linear-gradient(180deg, rgba(26,34,53,.7) 0%, rgba(15,20,32,.95) 100%);
  border:1px solid var(--border);
  border-radius:var(--r-lg);
  padding:var(--sp3) var(--sp5);
  margin-bottom:var(--sp4);
  box-shadow:var(--sh-lg);
  position:relative;
  overflow:hidden;
  transition:border-color .3s var(--ease);
}
.cmd-header::after {
  content:''; position:absolute; bottom:0; left:0; right:0; height:1px;
  background:linear-gradient(90deg, transparent, var(--accent) 20%, var(--accent-2) 50%, var(--accent) 80%, transparent);
  opacity:.7;
}
.cmd-header.cb-tripped {
  border-color:rgba(255,59,92,.5);
  animation:cb-pulse 2s ease-in-out infinite;
}
@keyframes cb-pulse {
  0%,100% { box-shadow:var(--sh-lg),0 0 0 rgba(255,59,92,0); }
  50% { box-shadow:var(--sh-lg),0 0 28px rgba(255,59,92,.35); }
}
.hdr-row { display:flex; align-items:center; justify-content:space-between; gap:var(--sp3); flex-wrap:wrap; }
.hdr-top { margin-bottom:var(--sp3); }
.brand { display:flex; align-items:center; gap:var(--sp3); flex-wrap:wrap; }
.logo-orb {
  width:44px; height:44px; border-radius:50%;
  background:radial-gradient(circle at 30% 25%, #00d4ff 0%, #7c3aed 70%, #4a1d8f 100%);
  display:flex; align-items:center; justify-content:center;
  font-size:22px; color:#fff;
  box-shadow:0 0 24px rgba(0,212,255,.4), inset 0 0 12px rgba(255,255,255,.3);
  animation:orb-pulse 3.5s ease-in-out infinite;
  flex-shrink:0;
}
@keyframes orb-pulse {
  0%,100% { box-shadow:0 0 24px rgba(0,212,255,.4), inset 0 0 12px rgba(255,255,255,.3); }
  50% { box-shadow:0 0 36px rgba(0,212,255,.7), inset 0 0 16px rgba(255,255,255,.5); }
}
.brand-txt { display:flex; flex-direction:column; }
.brand-name {
  font-size:19px; font-weight:800; letter-spacing:-.02em;
  background:linear-gradient(135deg, var(--text) 0%, var(--accent) 100%);
  -webkit-background-clip:text; -webkit-text-fill-color:transparent;
  background-clip:text;
}
.brand-name .ver {
  font-family:var(--mono); font-size:11px; font-weight:600;
  padding:2px 7px; margin-left:6px; border-radius:5px;
  background:rgba(0,212,255,.15); color:var(--accent);
  -webkit-text-fill-color:var(--accent);
  border:1px solid rgba(0,212,255,.3);
  vertical-align:middle;
}
.brand-tag { font-size:11.5px; color:var(--muted); letter-spacing:.02em; }
.owner-chip {
  display:inline-flex; align-items:center; gap:6px;
  padding:5px 12px;
  border-radius:999px;
  font-size:12px; font-weight:600;
  background:linear-gradient(135deg, rgba(168,85,247,.15), rgba(124,58,237,.15));
  border:1px solid rgba(168,85,247,.35);
  color:#d2a8ff;
  backdrop-filter:blur(10px);
}
.hdr-right { display:flex; align-items:center; gap:var(--sp2); flex-wrap:wrap; }
.alert-toggle-btn {
  display:inline-flex; align-items:center; gap:6px;
  padding:6px 12px; border-radius:999px;
  font-size:12px; font-weight:700; cursor:pointer;
  font-family:var(--sans);
  background:rgba(255,184,0,.12);
  color:var(--warning);
  border:1px solid rgba(255,184,0,.38);
  transition:all .18s var(--ease);
}
.alert-toggle-btn:hover {
  transform:translateY(-1px);
  box-shadow:0 0 14px rgba(255,184,0,.28);
}
.alert-toggle-btn.alerts-on {
  background:rgba(0,230,118,.14);
  color:var(--success);
  border-color:rgba(0,230,118,.45);
  box-shadow:0 0 14px rgba(0,230,118,.18);
}
.ts-cell { font-size:11.5px; line-height:1.35; white-space:nowrap; }
.ts-utc { font-size:10px; }
tr.stage-sl td:first-child { box-shadow:inset 3px 0 0 var(--danger); }
.sig-live { animation:foot-pulse 2s ease-in-out infinite; }
.toast-stack {
  position:fixed; right:18px; bottom:18px; z-index:9999;
  display:flex; flex-direction:column; gap:10px;
  max-width:410px; width:calc(100vw - 36px);
  pointer-events:none;
}
.alpha-toast {
  pointer-events:auto;
  display:flex; align-items:flex-start; justify-content:space-between; gap:10px;
  padding:12px 14px; border-radius:12px;
  background:rgba(13,21,35,.96);
  backdrop-filter:blur(14px);
  border:1px solid rgba(0,212,255,.42);
  border-left:4px solid var(--accent);
  box-shadow:0 16px 40px rgba(0,0,0,.6), 0 0 24px rgba(0,212,255,.15);
  color:var(--text);
  animation:toast-in .22s var(--ease);
}
.alpha-toast.toast-buy { border-color:rgba(0,230,118,.45); border-left-color:var(--success); }
.alpha-toast.toast-sell { border-color:rgba(255,59,92,.45); border-left-color:var(--danger); }
.alpha-toast.toast-tp { border-color:rgba(255,184,0,.45); border-left-color:var(--warning); }
.alpha-toast-body { display:flex; flex-direction:column; gap:3px; min-width:0; }
.alpha-toast-title { font-size:12px; font-weight:700; color:var(--accent); letter-spacing:.02em; }
.alpha-toast.toast-buy .alpha-toast-title { color:var(--success); }
.alpha-toast.toast-sell .alpha-toast-title { color:var(--danger); }
.alpha-toast.toast-tp .alpha-toast-title { color:var(--warning); }
.alpha-toast-msg { font-size:12.5px; font-weight:600; line-height:1.4; word-break:break-word; }
.alpha-toast-time { font-size:10.5px; color:var(--muted); font-family:var(--mono); }
.alpha-toast-close {
  border:0; background:transparent; color:var(--muted);
  cursor:pointer; font-size:16px; line-height:1; padding:2px 4px;
}
.alpha-toast-close:hover { color:var(--text); }
@keyframes toast-in {
  from { opacity:0; transform:translateY(12px) scale(.97); }
  to { opacity:1; transform:translateY(0) scale(1); }
}
.live-badge {
  display:inline-flex; align-items:center; gap:8px;
  padding:6px 14px; border-radius:999px;
  font-size:12px; font-weight:700; letter-spacing:.06em;
  background:rgba(0,230,118,.12);
  color:var(--success);
  border:1px solid rgba(0,230,118,.35);
  position:relative;
}
.live-dot {
  width:8px; height:8px; border-radius:50%;
  background:var(--success);
  box-shadow:0 0 8px var(--success);
  position:relative;
}
.live-dot::after {
  content:''; position:absolute; inset:0; border-radius:50%;
  background:var(--success);
  animation:ping 1.5s cubic-bezier(0,0,.2,1) infinite;
}
@keyframes ping {
  0% { transform:scale(1); opacity:.7; }
  80%,100% { transform:scale(2.5); opacity:0; }
}
.hdr-mid {
  padding-top:var(--sp3);
  border-top:1px solid var(--border);
  gap:var(--sp4);
  justify-content:flex-start;
}
.hdr-metric {
  display:inline-flex; align-items:center; gap:6px;
  font-size:12.5px; color:var(--muted);
}
.hdr-metric .k { font-weight:500; }
.hdr-metric b { color:var(--text); font-family:var(--mono); font-weight:600; }
.hdr-metric .ico { font-size:14px; }
.hdr-sep { width:1px; height:16px; background:var(--border-hi); }

.pill {
  display:inline-flex; align-items:center; gap:4px;
  padding:4px 10px; border-radius:999px;
  font-size:11.5px; font-weight:600; letter-spacing:.01em;
  border:1px solid transparent; white-space:nowrap;
}
.pill-ok { background:var(--success-dim); color:var(--success); border-color:rgba(0,230,118,.35); }
.pill-bad { background:var(--danger-dim); color:var(--danger); border-color:rgba(255,59,92,.35); }
.pill-warn { background:var(--warning-dim); color:var(--warning); border-color:rgba(255,184,0,.35); }
.pill-accent { background:var(--accent-dim); color:var(--accent); border-color:rgba(0,212,255,.35); }
.pill-extreme { background:var(--extreme-dim); color:var(--extreme); border-color:rgba(168,85,247,.35); }
.pill-muted { background:rgba(139,149,167,.1); color:var(--muted); border-color:rgba(139,149,167,.25); }

.kpi-grid {
  display:grid; grid-template-columns:repeat(auto-fit, minmax(170px, 1fr));
  gap:var(--sp3); margin-bottom:var(--sp4);
}
.kpi {
  background:linear-gradient(180deg, #111827 0%, #0d1523 100%);
  border:1px solid var(--border);
  border-left:3px solid var(--accent);
  border-radius:var(--r);
  padding:var(--sp3) var(--sp4);
  box-shadow:var(--sh-md);
  transition:all .22s var(--ease);
  position:relative;
  overflow:hidden;
}
.kpi::after {
  content:''; position:absolute; top:0; left:0; right:0; height:1px;
  background:linear-gradient(90deg, transparent, rgba(255,255,255,.08), transparent);
}
.kpi:hover {
  transform:translateY(-2px);
  border-left-width:4px;
  box-shadow:var(--sh-lg);
}
.kpi.accent-success { border-left-color:var(--success); }
.kpi.accent-danger { border-left-color:var(--danger); }
.kpi.accent-warning { border-left-color:var(--warning); }
.kpi.accent-extreme { border-left-color:var(--extreme); }
.kpi.accent-accent { border-left-color:var(--accent); }
.kpi-head { display:flex; align-items:center; gap:8px; margin-bottom:8px; }
.kpi-icon {
  width:28px; height:28px; border-radius:8px;
  display:inline-flex; align-items:center; justify-content:center;
  background:rgba(255,255,255,.04);
  border:1px solid var(--border-hi);
  font-size:14px;
}
.kpi.accent-success .kpi-icon { background:var(--success-dim); border-color:rgba(0,230,118,.3); }
.kpi.accent-danger .kpi-icon { background:var(--danger-dim); border-color:rgba(255,59,92,.3); }
.kpi.accent-warning .kpi-icon { background:var(--warning-dim); border-color:rgba(255,184,0,.3); }
.kpi.accent-extreme .kpi-icon { background:var(--extreme-dim); border-color:rgba(168,85,247,.3); }
.kpi.accent-accent .kpi-icon { background:var(--accent-dim); border-color:rgba(0,212,255,.3); }
.kpi-label {
  font-size:11.5px; font-weight:600; letter-spacing:.03em;
  color:var(--muted); text-transform:uppercase;
}
.kpi-val {
  font-family:var(--mono); font-size:26px; font-weight:700;
  letter-spacing:-.02em; line-height:1.1;
  color:var(--text);
}
.kpi-val.up { color:var(--success); text-shadow:0 0 20px rgba(0,230,118,.25); }
.kpi-val.down { color:var(--danger); text-shadow:0 0 20px rgba(255,59,92,.25); }
.kpi-sub { font-size:11.5px; color:var(--muted); margin-top:4px; font-family:var(--mono); }
.kpi-glow-up { box-shadow:var(--sh-md), inset 0 0 24px rgba(0,230,118,.06); }
.kpi-glow-down { box-shadow:var(--sh-md), inset 0 0 24px rgba(255,59,92,.06); }

.split-wrap {
  background:linear-gradient(180deg, #111827 0%, #0d1523 100%);
  border:1px solid var(--border);
  border-radius:var(--r);
  padding:var(--sp3) var(--sp4);
  margin-bottom:var(--sp4);
  box-shadow:var(--sh-sm);
}
.split-labels {
  display:flex; justify-content:space-between;
  font-size:12px; font-weight:600;
  margin-bottom:8px; font-family:var(--mono);
}
.split-track {
  height:8px; border-radius:999px;
  background:#1a2235; overflow:hidden;
  display:flex;
  box-shadow:inset 0 1px 2px rgba(0,0,0,.4);
}
.split-win { background:linear-gradient(90deg,#00b359,#00e676); height:100%; transition:width .5s var(--ease); }
.split-loss { background:linear-gradient(90deg,#ff3b5c,#c81e3f); height:100%; transition:width .5s var(--ease); }

.cards-grid {
  display:grid; grid-template-columns:repeat(auto-fit, minmax(300px, 1fr));
  gap:var(--sp3); margin-bottom:var(--sp4);
}
.asset-card {
  background:
    radial-gradient(circle at 100% 0%, var(--tint, transparent) 0%, transparent 55%),
    linear-gradient(180deg, #111827 0%, #0d1523 100%);
  border:1px solid var(--border);
  border-radius:var(--r);
  padding:var(--sp4);
  box-shadow:var(--sh-md);
  transition:all .22s var(--ease);
  position:relative;
  overflow:hidden;
}
.asset-card:hover {
  transform:translateY(-3px);
  border-color:rgba(0,212,255,.4);
  box-shadow:var(--sh-lg), 0 0 24px rgba(0,212,255,.08);
}
.asset-head {
  display:flex; justify-content:space-between; align-items:center;
  margin-bottom:var(--sp2);
}
.asset-sym-wrap { display:flex; align-items:center; gap:8px; }
.asset-sym-dot {
  width:14px; height:14px; border-radius:50%;
  box-shadow:0 0 10px currentColor;
}
.asset-sym { font-size:15px; font-weight:700; letter-spacing:-.01em; }
.asset-price {
  font-family:var(--mono); font-size:20px; font-weight:700;
  color:var(--text); letter-spacing:-.02em;
}
.spark {
  width:100%; height:42px; display:block;
  margin:6px 0 var(--sp3);
}
.asset-body { display:flex; flex-direction:column; gap:8px; }
.asset-row {
  display:flex; justify-content:space-between; align-items:center;
  font-size:12.5px; gap:8px;
}
.ar-lbl { color:var(--muted); font-weight:500; flex-shrink:0; }
.badge {
  display:inline-flex; align-items:center; gap:4px;
  padding:2px 8px; border-radius:6px;
  font-size:11.5px; font-weight:700;
}
.badge-bull { background:var(--success-dim); color:var(--success); }
.badge-bear { background:var(--danger-dim); color:var(--danger); }
.badge-neutral { background:rgba(139,149,167,.12); color:var(--muted); }
.ob-wrap { display:flex; align-items:center; gap:8px; }
.ob-bar {
  width:80px; height:6px; border-radius:999px;
  background:#1a2235; overflow:hidden; display:flex;
  box-shadow:inset 0 1px 2px rgba(0,0,0,.4);
}
.ob-bid { background:linear-gradient(90deg,#00b359,#00e676); height:100%; }
.ob-ask { background:linear-gradient(90deg,#c81e3f,#ff3b5c); height:100%; }
.abs-wrap { display:flex; align-items:center; gap:8px; }
.abs-bar {
  width:80px; height:6px; border-radius:999px;
  background:#1a2235; overflow:hidden;
  box-shadow:inset 0 1px 2px rgba(0,0,0,.4);
}
.abs-fill { height:100%; transition:width .4s var(--ease); }
.abs-buy { background:linear-gradient(90deg,#00b359,#00e676); box-shadow:0 0 8px rgba(0,230,118,.4); }
.abs-sell { background:linear-gradient(90deg,#c81e3f,#ff3b5c); box-shadow:0 0 8px rgba(255,59,92,.4); }
.abs-neutral { background:linear-gradient(90deg,#0891b2,#00d4ff); }
.abs-lbl { font-size:11px; color:var(--muted); }
.asset-foot {
  margin-top:var(--sp3); padding:8px var(--sp3);
  border-radius:8px; text-align:center;
  font-size:11.5px; font-weight:700; letter-spacing:.06em;
}
.foot-active {
  background:var(--success-dim); color:var(--success);
  border:1px solid rgba(0,230,118,.35);
  animation:foot-pulse 2s ease-in-out infinite;
}
@keyframes foot-pulse {
  0%,100% { box-shadow:0 0 0 rgba(0,230,118,0); }
  50% { box-shadow:0 0 16px rgba(0,230,118,.3); }
}
.foot-wait {
  background:var(--warning-dim); color:var(--warning);
  border:1px solid rgba(255,184,0,.35);
}
.foot-quiet {
  background:rgba(139,149,167,.08); color:var(--dim);
  border:1px solid rgba(139,149,167,.2);
}

.section-title {
  display:flex; align-items:center; gap:10px;
  margin:var(--sp5) 0 var(--sp3);
  font-size:15px; font-weight:700;
  letter-spacing:-.01em;
}
.section-title::before {
  content:''; width:3px; height:16px; border-radius:2px;
  background:linear-gradient(180deg, var(--accent), var(--accent-2));
}
.sub-note { font-size:12px; color:var(--muted); margin-bottom:var(--sp3); }

.table-wrap {
  background:linear-gradient(180deg, #0f172a 0%, #0b1220 100%);
  border:1px solid var(--border);
  border-radius:var(--r);
  overflow:hidden;
  box-shadow:var(--sh-md);
  margin-bottom:var(--sp4);
}
.table-scroll { max-height:520px; overflow-y:auto; overflow-x:auto; }
table { border-collapse:collapse; width:100%; font-size:12.5px; }
thead th {
  position:sticky; top:0; z-index:10;
  background:linear-gradient(180deg, #1a2332 0%, #131a26 100%);
  color:var(--accent);
  text-transform:uppercase;
  font-size:10.5px; font-weight:700; letter-spacing:.08em;
  padding:10px 10px; text-align:center;
  border-bottom:1px solid var(--border-hi);
}
tbody td {
  padding:9px 10px; text-align:center;
  border-bottom:1px solid rgba(31,42,61,.6);
  transition:background .15s var(--ease);
}
tbody tr:nth-child(even) td { background:rgba(255,255,255,.012); }
tbody tr:hover td { background:rgba(0,212,255,.05); }
tbody tr:first-child td { transition:box-shadow .15s var(--ease); }
tbody tr:hover td:first-child { box-shadow:inset 2px 0 0 var(--accent); }
tr.stage-open td:first-child { box-shadow:inset 3px 0 0 var(--accent); }
tr.stage-tp1 td:first-child { box-shadow:inset 3px 0 0 var(--warning); }
tr.stage-tp2 td:first-child { box-shadow:inset 3px 0 0 var(--success); }
.reason-cell { text-align:left; color:var(--muted); font-size:12px; }
.tp-cell { font-size:11.5px; }
.tp-num { color:var(--text); }
.tp-sep { color:var(--dim); margin:0 2px; }
.pnl-pct { font-size:10.5px; color:var(--muted); display:block; }
.qty-cell { font-size:11.5px; line-height:1.35; white-space:nowrap; }
.qty-rem { font-size:10.5px; color:var(--muted); }

.empty-state { padding:32px 16px; text-align:center; }
.empty-ico { font-size:32px; margin-bottom:8px; opacity:.7; }
.empty-title { font-size:14px; font-weight:600; color:var(--text); margin-bottom:4px; }
.empty-sub { font-size:12px; color:var(--muted); }

.ctl-form { display:inline-flex; align-items:center; gap:5px; }
.tok-input {
  width:56px; padding:4px 6px;
  border-radius:6px;
  border:1px solid var(--border);
  background:#0a0e1a; color:var(--text);
  font-size:11px; font-family:var(--mono);
  transition:all .15s var(--ease);
}
.tok-input:focus {
  outline:none; border-color:var(--accent);
  box-shadow:0 0 0 2px rgba(0,212,255,.2);
}
.tok-missing {
  font-size:10.5px; color:var(--warning);
  background:var(--warning-dim);
  padding:3px 8px; border-radius:5px;
}
.btn-ctl {
  border:0; cursor:pointer;
  padding:4px 10px; border-radius:6px;
  font-size:11px; font-weight:700;
  font-family:var(--sans); letter-spacing:.02em;
  transition:all .15s var(--ease);
}
.btn-primary { background:linear-gradient(135deg,#00d4ff,#0891b2); color:#001018; }
.btn-primary:hover { box-shadow:0 0 16px rgba(0,212,255,.4); transform:translateY(-1px); }
.btn-primary:active { transform:scale(.95); }
.btn-danger {
  background:linear-gradient(135deg,#ff3b5c,#c81e3f);
  color:#fff; box-shadow:0 4px 12px rgba(255,59,92,.25);
}
.btn-danger:hover { box-shadow:0 0 20px rgba(255,59,92,.5); transform:translateY(-1px); }
.btn-danger:active { transform:scale(.95); }
.btn-warning { background:linear-gradient(135deg,#ffb800,#d97706); color:#1a1a00; }
.btn-warning:hover { box-shadow:0 0 16px rgba(255,184,0,.4); transform:translateY(-1px); }
.btn-warning:active { transform:scale(.95); }

.links-dock {
  display:flex; flex-wrap:wrap; gap:8px;
  padding:var(--sp3);
  background:rgba(17,24,39,.55);
  backdrop-filter:blur(12px);
  border:1px solid var(--border);
  border-radius:var(--r);
  margin:var(--sp4) 0;
}
.links-dock a {
  display:inline-flex; align-items:center; gap:6px;
  padding:7px 13px;
  background:rgba(255,255,255,.03);
  border:1px solid var(--border);
  border-radius:8px;
  color:var(--muted);
  text-decoration:none;
  font-size:12px; font-weight:600;
  transition:all .15s var(--ease);
}
.links-dock a:hover {
  background:rgba(0,212,255,.08);
  border-color:var(--accent);
  color:var(--text);
  transform:translateY(-1px);
  box-shadow:0 4px 12px rgba(0,212,255,.15);
}

.foot {
  display:flex; justify-content:space-between; align-items:center;
  flex-wrap:wrap; gap:var(--sp3);
  padding:var(--sp4) var(--sp5);
  margin-top:var(--sp4);
  border-radius:var(--r);
  color:var(--muted);
  font-size:12px;
  position:relative;
  overflow:hidden;
  transition:background .3s var(--ease), border-color .3s var(--ease);
  background:var(--foot-bg);
  border:var(--foot-border);
  box-shadow:var(--foot-glow);
  backdrop-filter:var(--foot-blur);
  -webkit-backdrop-filter:var(--foot-blur);
}
.foot::before {
  content:''; position:absolute; top:0; left:0; right:0; height:1px;
  background:var(--foot-topline);
  opacity:.85;
}
.foot b { color:var(--text); }
.refresh-ring {
  display:inline-block; width:12px; height:12px;
  border:2px solid var(--border-hi);
  border-top-color:var(--accent);
  border-radius:50%;
  animation:spin 15s linear infinite;
  vertical-align:middle;
  margin-right:6px;
}
@keyframes spin { from{transform:rotate(0)} to{transform:rotate(360deg)} }

.two-col {
  display:grid; grid-template-columns:repeat(auto-fit, minmax(320px, 1fr));
  gap:var(--sp3);
}

@media (max-width: 720px) {
  body { padding:10px; }
  .cmd-header { padding:var(--sp3); }
  .kpi-grid { grid-template-columns:repeat(2, 1fr); gap:8px; }
  .kpi-val { font-size:22px; }
  .asset-price { font-size:17px; }
  .hdr-mid { gap:10px; }
}
</style>
</head>
<body>
<div id="live-shell">

<header class="cmd-header ${hdrCbCls}">
  <div class="hdr-row hdr-top">
    <div class="brand">
      <div class="logo-orb">🤖</div>
      <div class="brand-txt">
        <div class="brand-name">AlphaBot<span class="ver">v11.0</span></div>
        <div class="brand-tag">AI Command Deck · SMC + Scale-Out Engine</div>
      </div>
      <span class="owner-chip">👤 ${safeOwner}</span>
    </div>
    <div class="hdr-right">
      ${roleChipHtml}
      <button type="button" id="alerts-toggle-btn" class="alert-toggle-btn" onclick="window.__alphaToggleAlerts && window.__alphaToggleAlerts()">
        Enable Live Alerts 🔔
      </button>
      ${streamBadgeHtml}
      <span class="live-badge"><span class="live-dot"></span>LIVE</span>
      ${logoutBtnHtml}
    </div>
  </div>
  <div class="hdr-row hdr-mid">
    <div class="hdr-metric"><span class="ico">⏱️</span><span class="k">Uptime</span><b>${esc(uptimeStr)}</b></div>
    <div class="hdr-sep"></div>
    <div class="hdr-metric"><span class="ico">🕒</span><span class="k">Session</span><b>${esc(session.name)}</b></div>
    <div class="hdr-sep"></div>
    <div class="hdr-metric"><span class="ico">😨</span><span class="k">F&amp;G</span><b>${esc(fgVal)}</b></div>
    <div class="hdr-sep"></div>
    <div class="hdr-metric"><span class="ico">🛡️</span>${cbStatus}</div>
    <div class="hdr-sep"></div>
    <div class="hdr-metric">
      <span class="pill pill-accent">⚡ Active ${activeCount}</span>
      <span class="pill pill-warn">⏳ Queue ${pendingCount}</span>
      <span class="pill ${cvdBadgeCls}">${esc(cvdBadgeTxt)}</span>
    </div>
  </div>
</header>

<section class="kpi-grid">
  <div class="kpi accent-success">
    <div class="kpi-head"><div class="kpi-icon">🎯</div><div class="kpi-label">Accepted</div></div>
    <div class="kpi-val up">${acceptedCnt}</div>
    <div class="kpi-sub">Approved setups</div>
  </div>
  <div class="kpi accent-danger">
    <div class="kpi-head"><div class="kpi-icon">🛡️</div><div class="kpi-label">Rejected</div></div>
    <div class="kpi-val down">${rejectedCnt}</div>
    <div class="kpi-sub">Screened out</div>
  </div>
  <div class="kpi accent-success">
    <div class="kpi-head"><div class="kpi-icon">🏆</div><div class="kpi-label">Win Rate</div></div>
    <div class="kpi-val up">${winPct.toFixed(1)}%</div>
    <div class="kpi-sub">${wins} wins</div>
  </div>
  <div class="kpi accent-danger">
    <div class="kpi-head"><div class="kpi-icon">📉</div><div class="kpi-label">Loss Rate</div></div>
    <div class="kpi-val down">${lossPct.toFixed(1)}%</div>
    <div class="kpi-sub">${losses} losses</div>
  </div>
  <div class="kpi accent-accent">
    <div class="kpi-head"><div class="kpi-icon">📊</div><div class="kpi-label">Closed</div></div>
    <div class="kpi-val">${closedTotal}</div>
    <div class="kpi-sub">${wins}W · ${losses}L</div>
  </div>
  <div class="kpi accent-success kpi-glow-up">
    <div class="kpi-head"><div class="kpi-icon">🟢</div><div class="kpi-label">Gross Profit</div></div>
    <div class="kpi-val up">▲ +$${fmtMoney(grossProfit)}</div>
    <div class="kpi-sub">${wins} winning trades</div>
  </div>
  <div class="kpi accent-danger kpi-glow-down">
    <div class="kpi-head"><div class="kpi-icon">🔴</div><div class="kpi-label">Gross Loss</div></div>
    <div class="kpi-val down">▼ -$${fmtMoney(grossLoss)}</div>
    <div class="kpi-sub">${losses} losing trades</div>
  </div>
  <div class="kpi accent-extreme ${pnlGlowCls}">
    <div class="kpi-head"><div class="kpi-icon">💰</div><div class="kpi-label">Net PnL</div></div>
    <div class="kpi-val ${pnlCls}">${pnlArrow} ${fmtSignedMoney(totalPnl)}</div>
    <div class="kpi-sub">Gross Profit - Gross Loss</div>
  </div>
</section>

<div class="split-wrap">
  <div class="split-labels">
    <span class="up">Profit ${winPct.toFixed(1)}% · ${wins}W</span>
    <span class="down">Loss ${lossPct.toFixed(1)}% · ${losses}L</span>
  </div>
  <div class="split-track">
    <div class="split-win" style="width:${winBarW.toFixed(1)}%"></div>
    <div class="split-loss" style="width:${lossBarW.toFixed(1)}%"></div>
  </div>
</div>

<h2 class="section-title">🪙 Live Asset Panels</h2>
<div class="cards-grid">${assetCardsHtml}</div>

<h2 class="section-title">⚡ Impulse Radar — "Bot chup kyun hai?"</h2>
<div class="sub-note">
  Trigger: 15m range ≥ ${p15.range_mult}× ATR (5m: ${p5.range_mult}×) ·
  body ≥ ${p15.body_ratio} · vol ≥ ${p15.vol_mult}× ya breakout ·
  Thrust: 4-bar net move ≥ ${p15.thrust_mult}× ATR
</div>
<div class="table-wrap"><div class="table-scroll"><table>
<thead><tr>
  <th>Asset</th><th>5m Range/ATR · Vol</th><th>15m Range/ATR · Vol</th>
  <th>15m Thrust</th><th>Active Impulse</th><th>Last Decision</th>
</tr></thead>
<tbody>${radarRows}</tbody>
</table></div></div>

<h2 class="section-title">🧯 Signal Funnel — 24h Gate Analysis</h2>
<div class="two-col">
  <div class="table-wrap"><div class="table-scroll"><table>
    <thead><tr><th>Gate</th><th>Count</th></tr></thead>
    <tbody>${gateRows}</tbody>
  </table></div></div>
  <div class="table-wrap"><div class="table-scroll"><table>
    <thead><tr><th>Top Reasons</th><th>Count</th></tr></thead>
    <tbody>${reasonRows}</tbody>
  </table></div></div>
</div>

${autopsyHtml}

<h2 class="section-title">⏳ 5m Verification Queue · OrderBook Wall Check</h2>
<div class="table-wrap"><div class="table-scroll"><table>
<thead><tr>
  <th>Asset</th><th>Direction</th><th>Trigger Price</th><th>Score</th><th>Tier</th><th>Status</th>
</tr></thead>
<tbody>${pendingRows}</tbody>
</table></div></div>

<h2 class="section-title">⚡ Active Trades · 3-Tier Scale-Out</h2>
<div class="table-wrap"><div class="table-scroll"><table>
<thead><tr>
  <th>ID</th><th>Asset</th><th>Dir</th><th>Qty / Rem</th><th>Entry</th><th>Current</th>
  <th>SL</th><th>TP1 / TP2 / TP3</th><th>Scale-Out</th><th>Unrealized</th><th>Action</th>
</tr></thead>
<tbody>${activeRows}</tbody>
</table></div></div>

<h2 class="section-title">🚨 Live Signal Feed (Last 15 Alerts)</h2>
<div class="sub-note">Latest 15 fired signals persisted across refreshes &amp; restarts (IST + UTC)</div>
<div class="table-wrap"><div class="table-scroll"><table>
<thead><tr>
  <th>Time (IST / UTC)</th><th>Asset</th><th>Dir</th><th>Source</th><th>Score</th>
  <th>Entry</th><th>SL</th><th>TP1 / TP2 / TP3</th><th>Live Status</th>
</tr></thead>
<tbody>${signalFeedRows}</tbody>
</table></div></div>

<h2 class="section-title">📋 Latest 15m Signal Evaluations</h2>
<div class="table-wrap"><div class="table-scroll"><table>
<thead><tr>
  <th>Asset</th><th>Time (UTC)</th><th>Price</th><th>Dir</th><th>Score</th><th>Status</th><th>Institutional Breakdown</th>
</tr></thead>
<tbody>${obsRows}</tbody>
</table></div></div>

<div class="links-dock">
  <a href="/observations" target="_blank">📄 Observations</a>
  <a href="/rejections" target="_blank">📄 Rejections</a>
  <a href="/api/signals" target="_blank">🚨 Signal Feed API</a>
  <a href="/api/state" target="_blank">🧩 API State</a>
  <a href="/api/diagnostics" target="_blank">🩺 Diagnostics</a>
  ${adminLinksHtml}
</div>

<footer class="foot">
  <div>🏛️ <b>AlphaBot v11.0 PRO</b> · SMC + Scale-Out + CB Shield</div>
  <div><span class="refresh-ring"></span>Live Sync · <b>15s + Real-Time Alerts</b></div>
  <div>Owner: <b>${safeOwner}</b></div>
</footer>

</div>
<div id="toast-stack" class="toast-stack" aria-live="polite"></div>

<script>
(function () {
  var ALERTS_KEY = 'alphabot_alerts_enabled_v1';
  var SEEN_KEY = 'alphabot_seen_alerts_v1';
  var audioCtx = null;
  var alertsEnabled = false;
  var seeded = false;
  var seenList = [];
  var seenSet = new Set();

  try {
    alertsEnabled = localStorage.getItem(ALERTS_KEY) === '1';
    var saved = JSON.parse(localStorage.getItem(SEEN_KEY) || '[]');
    if (Array.isArray(saved)) {
      seenList = saved.slice(-120);
      seenSet = new Set(seenList);
    }
  } catch (e) {}

  function markSeen(id) {
    if (!id || seenSet.has(id)) return false;
    seenSet.add(id);
    seenList.push(id);
    if (seenList.length > 120) {
      var drop = seenList.shift();
      if (drop) seenSet.delete(drop);
    }
    try { localStorage.setItem(SEEN_KEY, JSON.stringify(seenList)); } catch (e) {}
    return true;
  }

  function ensureAudio() {
    try {
      var Ctx = window.AudioContext || window.webkitAudioContext;
      if (!Ctx) return null;
      if (!audioCtx) audioCtx = new Ctx();
      if (audioCtx.state === 'suspended') audioCtx.resume();
      return audioCtx;
    } catch (e) {
      return null;
    }
  }

  function playChime(kind) {
    var ctx = ensureAudio();
    if (!ctx) return;
    try {
      var now = ctx.currentTime;
      var notes = kind === 'SL'
        ? [392, 311.13]
        : kind === 'TEST'
          ? [659.25, 880]
          : kind === 'TP1' || kind === 'TP2' || kind === 'TP3'
            ? [587.33, 739.99, 880, 1174.66]
            : [523.25, 659.25, 783.99];
      for (var i = 0; i < notes.length; i++) {
        var osc = ctx.createOscillator();
        var gain = ctx.createGain();
        osc.type = kind === 'SL' ? 'triangle' : 'sine';
        osc.frequency.setValueAtTime(notes[i], now + i * 0.09);
        gain.gain.setValueAtTime(0.0001, now + i * 0.09);
        gain.gain.exponentialRampToValueAtTime(0.14, now + i * 0.09 + 0.02);
        gain.gain.exponentialRampToValueAtTime(0.0001, now + i * 0.09 + 0.28);
        osc.connect(gain);
        gain.connect(ctx.destination);
        osc.start(now + i * 0.09);
        osc.stop(now + i * 0.09 + 0.30);
      }
    } catch (e) {}
  }

  function syncAlertButton() {
    var btn = document.getElementById('alerts-toggle-btn');
    if (!btn) return;
    if (alertsEnabled) {
      btn.classList.add('alerts-on');
      btn.textContent = 'Live Alerts ON 🔔';
    } else {
      btn.classList.remove('alerts-on');
      btn.textContent = 'Enable Live Alerts 🔔';
    }
  }

  function showToast(title, msg, variant, tsMs) {
    var stack = document.getElementById('toast-stack');
    if (!stack) return;
    var el = document.createElement('div');
    el.className = 'alpha-toast ' + (variant || '');

    var body = document.createElement('div');
    body.className = 'alpha-toast-body';

    var tEl = document.createElement('div');
    tEl.className = 'alpha-toast-title';
    tEl.textContent = title;

    var mEl = document.createElement('div');
    mEl.className = 'alpha-toast-msg';
    mEl.textContent = msg;

    var timeEl = document.createElement('div');
    timeEl.className = 'alpha-toast-time';
    timeEl.textContent = new Date(tsMs || Date.now()).toLocaleTimeString([], { hour12: false });

    body.appendChild(tEl);
    body.appendChild(mEl);
    body.appendChild(timeEl);

    var closeBtn = document.createElement('button');
    closeBtn.type = 'button';
    closeBtn.className = 'alpha-toast-close';
    closeBtn.textContent = '×';
    closeBtn.onclick = function () { el.remove(); };

    el.appendChild(body);
    el.appendChild(closeBtn);
    stack.prepend(el);

    while (stack.children.length > 4) {
      stack.lastElementChild.remove();
    }
    setTimeout(function () {
      if (el.parentNode) el.remove();
    }, 10000);
  }

  function fireSystemNotification(ev) {
    if (!alertsEnabled) return;
    if (typeof Notification === 'undefined' || Notification.permission !== 'granted') return;
    try {
      var n = new Notification('AlphaBot · ' + ev.asset + ' ' + ev.direction + ' (' + ev.event_type + ')', {
        body: ev.message,
        tag: ev.event_id
      });
      n.onclick = function () {
        try { window.focus(); } catch (e) {}
        n.close();
      };
    } catch (e) {}
  }

  function handleAlert(ev) {
    if (!ev || !ev.event_id) return;
    if (!markSeen(ev.event_id)) return;

    var variant = ev.event_type === 'SL'
      ? 'toast-sell'
      : (ev.event_type === 'TP1' || ev.event_type === 'TP2' || ev.event_type === 'TP3')
        ? 'toast-tp'
        : ev.direction === 'BUY'
          ? 'toast-buy'
          : 'toast-sell';

    var title = 'AlphaBot · ' + ev.asset + ' ' + ev.direction + ' · ' + ev.event_type;
    showToast(title, ev.message, variant, ev.ts);
    if (alertsEnabled) {
      playChime(ev.event_type);
      fireSystemNotification(ev);
    }
    refreshDashboardShell();
  }

  function seedInitialEvents(events) {
    if (seeded || !Array.isArray(events)) return;
    for (var i = 0; i < events.length; i++) {
      if (events[i] && events[i].event_id) markSeen(events[i].event_id);
    }
    seeded = true;
  }

  window.__alphaToggleAlerts = function () {
    if (alertsEnabled) {
      alertsEnabled = false;
      try { localStorage.setItem(ALERTS_KEY, '0'); } catch (e) {}
      syncAlertButton();
      showToast('Live Alerts Paused', 'Browser sound & desktop alerts muted.', 'toast-tp', Date.now());
      return;
    }

    alertsEnabled = true;
    try { localStorage.setItem(ALERTS_KEY, '1'); } catch (e) {}
    ensureAudio();
    playChime('TEST');
    syncAlertButton();

    if (typeof Notification !== 'undefined' && Notification.permission === 'default') {
      Notification.requestPermission().then(function (perm) {
        var note = perm === 'granted'
          ? 'Sound chime + desktop notifications active.'
          : 'Sound chime active (browser notification permission dismissed).';
        showToast('Live Alerts Enabled', note, 'toast-buy', Date.now());
      }).catch(function () {});
    } else {
      showToast('Live Alerts Enabled', 'Instant toast, Web Audio chime & notifications active.', 'toast-buy', Date.now());
    }
  };

  var refreshing = false;
  function refreshDashboardShell() {
    if (refreshing) return;
    var active = document.activeElement;
    if (active && active.classList && active.classList.contains('tok-input') && active.value) return;
    refreshing = true;
    fetch(window.location.pathname + window.location.search, { cache: 'no-store' })
      .then(function (r) { return r.ok ? r.text() : null; })
      .then(function (html) {
        if (!html) return;
        var doc = new DOMParser().parseFromString(html, 'text/html');
        var nextShell = doc.getElementById('live-shell');
        var curShell = document.getElementById('live-shell');
        if (nextShell && curShell) {
          curShell.innerHTML = nextShell.innerHTML;
          syncAlertButton();
        }
      })
      .catch(function () {})
      .finally(function () { refreshing = false; });
  }

  if (alertsEnabled) {
    var unlockOnce = function () {
      ensureAudio();
      document.removeEventListener('pointerdown', unlockOnce);
      document.removeEventListener('keydown', unlockOnce);
    };
    document.addEventListener('pointerdown', unlockOnce, { passive: true });
    document.addEventListener('keydown', unlockOnce, { passive: true });
  }

  function pollSignalsFallback() {
    fetch('/api/signals', { cache: 'no-store' })
      .then(function (r) { return r.ok ? r.json() : null; })
      .then(function (data) {
        if (!data || !Array.isArray(data.alert_events)) return;
        if (!seeded) {
          seedInitialEvents(data.alert_events);
          return;
        }
        var ordered = data.alert_events.slice().reverse();
        for (var i = 0; i < ordered.length; i++) {
          handleAlert(ordered[i]);
        }
      })
      .catch(function () {});
  }

  function connectSse() {
    if (typeof EventSource === 'undefined') return;
    try {
      var es = new EventSource('/api/alerts/stream');
      es.addEventListener('hello', function (msg) {
        try {
          var payload = JSON.parse(msg.data);
          seedInitialEvents(payload.alert_events || []);
        } catch (e) {}
      });
      es.addEventListener('alert', function (msg) {
        try {
          var ev = JSON.parse(msg.data);
          seeded = true;
          handleAlert(ev);
        } catch (e) {}
      });
      es.onerror = function () {
        // EventSource auto-reconnects; fallback poller keeps running
      };
    } catch (e) {}
  }

  syncAlertButton();
  pollSignalsFallback();
  connectSse();
  setInterval(pollSignalsFallback, 5000);
  setInterval(refreshDashboardShell, 15000);
})();
</script>

</body>
</html>`;
}
