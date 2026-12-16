import { Config } from './config.js';
import { ActiveTrade, Direction } from './types.js';

export interface AutopsyRecord {
  trade_id: string;
  asset: string;
  direction: Direction;
  entry_time: number;
  exit_time?: number;
  entry: number;
  sl: number;
  tp1: number;
  tp2: number;
  tp3: number;
  exit_price?: number;
  risk: number;
  mfe_r: number;
  mae_r: number;
  result_r: number;
  outcome: 'OPEN' | 'WIN' | 'LOSS' | 'BREAKEVEN';
  diagnosis: string;
  session: string;
  source: string;
  status: 'OPEN' | 'CLOSED';
}

function esc(val: unknown): string {
  return String(val ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

/**
 * Pure observer/logger only — no auto-blocking logic.
 */
export class TradeAutopsy {
  private records = new Map<string, AutopsyRecord>();
  private onSave?: (record: AutopsyRecord) => void;

  setPersistenceCallback(cb: (record: AutopsyRecord) => void) {
    this.onSave = cb;
  }

  restoreRecords(records: AutopsyRecord[]) {
    for (const r of records) {
      if (r && r.trade_id) {
        this.records.set(String(r.trade_id), r);
      }
    }
  }

  registerOpen(trade: ActiveTrade, session: string, source = '15M') {
    const risk = Math.max(Math.abs(trade.entry - trade.sl), trade.entry * 0.004);
    const rec: AutopsyRecord = {
      trade_id: String(trade.id),
      asset: trade.asset,
      direction: trade.direction,
      entry_time: trade.entry_time,
      entry: trade.entry,
      sl: trade.sl,
      tp1: trade.tp1,
      tp2: trade.tp2,
      tp3: trade.tp3,
      risk,
      mfe_r: 0,
      mae_r: 0,
      result_r: 0,
      outcome: 'OPEN',
      diagnosis: 'RUNNING',
      session,
      source,
      status: 'OPEN',
    };
    this.records.set(rec.trade_id, rec);
    this.onSave?.(rec);
  }

  feedTick(asset: string, price: number) {
    for (const r of this.records.values()) {
      if (r.status !== 'OPEN' || r.asset !== asset || r.risk <= 0) continue;
      const move = r.direction === 'BUY' ? price - r.entry : r.entry - price;
      const curR = move / r.risk;
      if (curR > r.mfe_r) r.mfe_r = curR;
      if (curR < 0 && Math.abs(curR) > r.mae_r) r.mae_r = Math.abs(curR);
    }
  }

  closeTrade(tradeId: number, exitPrice: number, exitReason: string, realizedR?: number) {
    const r = this.records.get(String(tradeId));
    if (!r) return;
    const move = r.direction === 'BUY' ? exitPrice - r.entry : r.entry - exitPrice;
    const resR = realizedR !== undefined ? realizedR : r.risk > 0 ? move / r.risk : 0;
    r.exit_price = exitPrice;
    r.exit_time = Math.floor(Date.now() / 1000);
    r.result_r = Math.round(resR * 100) / 100;
    r.status = 'CLOSED';
    r.outcome = resR > 0.05 ? 'WIN' : resR < -0.05 ? 'LOSS' : 'BREAKEVEN';

    if (r.outcome === 'WIN') {
      r.diagnosis = r.mfe_r - resR >= Config.AUTOPSY_GAVE_BACK_R ? 'WIN_GAVE_BACK' : 'WIN_CLEAN';
    } else if (r.outcome === 'LOSS') {
      if (r.mfe_r >= Config.AUTOPSY_GAVE_BACK_R) r.diagnosis = 'LOSS_WAS_WINNING';
      else if (r.mfe_r < Config.AUTOPSY_NO_FOLLOW_R) r.diagnosis = 'LOSS_NO_FOLLOW_THROUGH';
      else r.diagnosis = `LOSS_${exitReason || 'SL'}`;
    } else {
      r.diagnosis = 'BREAKEVEN_EXIT';
    }
    this.onSave?.(r);
  }

  summary(days: number | null = 30) {
    const cutoff = days ? Math.floor(Date.now() / 1000) - days * 86400 : 0;
    const closed = Array.from(this.records.values()).filter(
      (r) => r.status === 'CLOSED' && (r.exit_time ?? 0) >= cutoff,
    );
    const n = closed.length;
    const wins = closed.filter((r) => r.outcome === 'WIN');
    const losses = closed.filter((r) => r.outcome === 'LOSS');
    const winR = wins.reduce((s, r) => s + r.result_r, 0);
    const lossR = Math.abs(losses.reduce((s, r) => s + r.result_r, 0));
    const avgWinR = wins.length ? winR / wins.length : 0;
    const avgLossR = losses.length ? lossR / losses.length : 0;
    const winRate = n ? (wins.length / n) * 100 : 0;
    const exp = n ? closed.reduce((s, r) => s + r.result_r, 0) / n : 0;
    const pf = lossR > 0 ? winR / lossR : winR > 0 ? 999 : 0;
    const beWr = avgWinR + avgLossR > 0 ? (avgLossR / (avgWinR + avgLossR)) * 100 : 50;

    const diagnosis: Record<string, number> = {};
    for (const r of closed) {
      diagnosis[r.diagnosis] = (diagnosis[r.diagnosis] || 0) + 1;
    }

    const segBucket = (getter: (r: AutopsyRecord) => string) => {
      const out: Record<string, { n: number; wins: number; win_rate: number; exp_r: number }> = {};
      for (const r of closed) {
        const k = getter(r) || 'UNKNOWN';
        if (!out[k]) out[k] = { n: 0, wins: 0, win_rate: 0, exp_r: 0 };
        out[k].n += 1;
        if (r.outcome === 'WIN') out[k].wins += 1;
        out[k].exp_r += r.result_r;
      }
      for (const k of Object.keys(out)) {
        out[k].win_rate = (out[k].wins / out[k].n) * 100;
        out[k].exp_r = out[k].exp_r / out[k].n;
      }
      return out;
    };

    const insights: string[] = [];
    if (n < Config.AUTOPSY_MIN_SAMPLE) {
      insights.push(
        `Sample abhi chhota hai (${n}/${Config.AUTOPSY_MIN_SAMPLE} closed trades) — live trades complete hone par detailed diagnosis dikhega.`,
      );
    }

    return {
      n_closed: n,
      wins: wins.length,
      losses: losses.length,
      win_rate: winRate,
      breakeven_win_rate: beWr,
      expectancy_r: exp,
      profit_factor_r: pf,
      avg_win_r: avgWinR,
      avg_loss_r: avgLossR,
      avg_mae_r_winners: wins.length ? wins.reduce((s, r) => s + r.mae_r, 0) / wins.length : 0,
      avg_mfe_r_losers: losses.length ? losses.reduce((s, r) => s + r.mfe_r, 0) / losses.length : 0,
      diagnosis,
      insights,
      by_asset: segBucket((r) => r.asset),
      by_direction: segBucket((r) => r.direction),
      by_session: segBucket((r) => r.session),
      by_source: segBucket((r) => r.source),
    };
  }

  openLive(): AutopsyRecord[] {
    return Array.from(this.records.values()).filter((r) => r.status === 'OPEN');
  }

  recent(limit = 8): AutopsyRecord[] {
    return Array.from(this.records.values())
      .filter((r) => r.status === 'CLOSED')
      .sort((a, b) => (b.exit_time ?? 0) - (a.exit_time ?? 0))
      .slice(0, limit);
  }

  exportCsv(days: number | null = null): string {
    const cutoff = days ? Math.floor(Date.now() / 1000) - days * 86400 : 0;
    const rows = Array.from(this.records.values()).filter(
      (r) => r.status === 'CLOSED' && (r.exit_time ?? 0) >= cutoff,
    );
    const header = 'trade_id,asset,direction,entry,sl,exit_price,mfe_r,mae_r,result_r,outcome,diagnosis,session,source';
    const lines = rows.map((r) =>
      [
        r.trade_id,
        r.asset,
        r.direction,
        r.entry,
        r.sl,
        r.exit_price ?? '',
        r.mfe_r.toFixed(2),
        r.mae_r.toFixed(2),
        r.result_r.toFixed(2),
        r.outcome,
        r.diagnosis,
        r.session,
        r.source,
      ].join(','),
    );
    return [header, ...lines].join('\n');
  }

  renderHtml(days = 30): string {
    if (!Config.AUTOPSY_ENABLED) return '';
    const s = this.summary(days);
    const n = s.n_closed;
    const box = (label: string, val: string, sub = '', cls = '', accent = 'accent-accent') =>
      `<div class='kpi ${accent}'><div class='kpi-head'><div class='kpi-label'>${esc(label)}</div></div>` +
      `<div class='kpi-val ${cls}'>${val}</div><div class='kpi-sub'>${esc(sub)}</div></div>`;

    const num = (v: unknown) => (Number.isFinite(Number(v)) ? Number(v) : 0);
    const exp = num(s.expectancy_r);
    const pf = num(s.profit_factor_r);
    const pfTxt = pf >= 999 ? '∞' : pf.toFixed(2);
    const boxes = [
      box('Closed Trades', `${n}`, `${s.wins}W / ${s.losses}L · last ${days}d`),
      box(
        'Win Rate',
        `${num(s.win_rate).toFixed(0)}%`,
        `breakeven ~${num(s.breakeven_win_rate).toFixed(0)}%`,
        s.win_rate >= s.breakeven_win_rate && n ? 'up' : 'down',
      ),
      box(
        'Expectancy',
        `${exp >= 0 ? '+' : ''}${exp.toFixed(2)}R`,
        `avg win ${num(s.avg_win_r).toFixed(2)}R · avg loss ${num(s.avg_loss_r).toFixed(2)}R`,
        exp >= 0 ? 'up' : 'down',
      ),
      box('Profit Factor (R)', pfTxt, 'gross win R / gross loss R', pf >= 1 ? 'up' : 'down'),
      box('Winners ka MAE', `${num(s.avg_mae_r_winners).toFixed(2)}R`, 'SL ke kitna paas se jeete'),
      box('Losers ka MFE', `${num(s.avg_mfe_r_losers).toFixed(2)}R`, 'haarne se pehle kitna profit dekha'),
    ].join('');

    const diagChips =
      Object.entries(s.diagnosis ?? {})
        .map(
          ([k, v]) =>
            `<span class='pill ${k.startsWith('WIN') ? 'pill-ok' : k.startsWith('LOSS') ? 'pill-bad' : 'pill-muted'}'>${esc(k)} · ${v}</span> `,
        )
        .join('') || "<span class='dim'>No data yet</span>";

    const ins = (s.insights ?? []).map((x) => `<li style='margin:6px 0'>${esc(x)}</li>`).join('');

    const recRows =
      this.recent(8)
        .map(
          (r) =>
            `<tr><td class='mono'>${esc(String(r.trade_id ?? '').slice(-6))}</td><td>${esc(r.asset)}</td><td>${esc(r.direction)}</td>` +
            `<td class='${r.outcome === 'WIN' ? 'up' : 'down'}'>${esc(r.outcome)}</td>` +
            `<td class='mono'>${num(r.mfe_r).toFixed(2)}R</td><td class='mono'>${num(r.mae_r).toFixed(2)}R</td>` +
            `<td class='mono ${num(r.result_r) >= 0 ? 'up' : 'down'}'>${num(r.result_r) >= 0 ? '+' : ''}${num(r.result_r).toFixed(2)}R</td>` +
            `<td class='reason-cell'>${esc(r.diagnosis)}</td></tr>`,
        )
        .join('') || "<tr><td colspan='8' class='dim'>Abhi koi closed trade nahi</td></tr>";

    const liveRows =
      this.openLive()
        .map(
          (o) =>
            `<tr><td class='mono'>${esc(String(o.trade_id ?? '').slice(-6))}</td><td>${esc(o.asset)}</td><td>${esc(o.direction)}</td>` +
            `<td class='mono'>${num(o.mfe_r).toFixed(2)}R</td><td class='mono'>${num(o.mae_r).toFixed(2)}R</td></tr>`,
        )
        .join('') || "<tr><td colspan='5' class='dim'>Koi open trade nahi</td></tr>";

    const segRows = (bucket: Record<string, { n: number; win_rate: number; exp_r: number }>) => {
      const items = Object.entries(bucket ?? {}).sort((a, b) => a[1].exp_r - b[1].exp_r);
      return (
        items
          .map(
            ([k, v]) =>
              `<tr><td>${esc(k)}</td><td class='mono'>${v.n}</td><td class='mono'>${num(v.win_rate).toFixed(0)}%</td>` +
              `<td class='mono ${num(v.exp_r) >= 0 ? 'up' : 'down'}'>${num(v.exp_r) >= 0 ? '+' : ''}${num(v.exp_r).toFixed(2)}R</td></tr>`,
          )
          .join('') || "<tr><td colspan='4' class='dim'>No data yet</td></tr>"
      );
    };

    const segTables = (
      [
        ['Asset', s.by_asset],
        ['Direction', s.by_direction],
        ['Session', s.by_session],
        ['Source', s.by_source],
      ] as const
    )
      .map(
        ([title, bucket]) =>
          `<div class='table-wrap'><div class='table-scroll'><table><thead><tr><th>${esc(title)}</th><th>N</th><th>Win</th><th>Exp</th></tr></thead>` +
          `<tbody>${segRows(bucket)}</tbody></table></div></div>`,
      )
      .join('');

    return (
      "<h2 class='section-title'>🔬 Trade Autopsy — Loss kahan se aa raha hai?</h2>" +
      `<section class='kpi-grid'>${boxes}</section>` +
      `<div class='table-wrap' style='padding:14px 16px;margin-bottom:12px'>` +
      `<div style='margin-bottom:8px'>${diagChips}</div>` +
      `<ul style='margin:0;padding-left:18px;font-size:13px;line-height:1.5'>${ins}</ul>` +
      `<div class='dim' style='margin-top:8px;font-size:11px'>Data export: <a href='/autopsy.csv'>/autopsy.csv</a> · <a href='/api/autopsy'>/api/autopsy</a></div></div>` +
      "<div class='two-col'>" +
      "<div class='table-wrap'><div class='table-scroll'><table><thead><tr><th>ID</th><th>Asset</th><th>Dir</th><th>Result</th><th>MFE</th><th>MAE</th><th>R</th><th>Diagnosis</th></tr></thead>" +
      `<tbody>${recRows}</tbody></table></div></div>` +
      "<div class='table-wrap'><div class='table-scroll'><table><thead><tr><th>Open ID</th><th>Asset</th><th>Dir</th><th>MFE live</th><th>MAE live</th></tr></thead>" +
      `<tbody>${liveRows}</tbody></table></div></div></div>` +
      `<div class='two-col' style='margin-top:12px'>${segTables}</div>`
    );
  }
}
