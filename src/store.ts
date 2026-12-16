import { Config } from './config.js';
import { MongoPersistence } from './mongoStore.js';
import {
  ActiveTrade,
  MemoryState,
  ObservationRecord,
  PendingSignal,
  RejectedRecord,
  SignalAlertEvent,
  SignalFeedItem,
} from './types.js';

export type AlertListener = (ev: SignalAlertEvent) => void;

export class InMemoryStore {
  memory: MemoryState;
  activeTrades = new Map<number, ActiveTrade>();
  pendingSignals = new Map<string, PendingSignal>();
  observations: ObservationRecord[] = [];
  rejections: RejectedRecord[] = [];
  signalFeed: SignalFeedItem[] = [];
  alertEvents: SignalAlertEvent[] = [];
  private alertListeners = new Set<AlertListener>();
  readonly mongo = new MongoPersistence();

  constructor() {
    const now = Math.floor(Date.now() / 1000);
    this.memory = {
      first_launch_timestamp: now,
      total_run_seconds: 0,
      total_signals_generated: 0,
      accepted_signals_count: 0,
      rejected_signals_count: 0,
      total_trades_closed: 0,
      total_wins: 0,
      total_losses: 0,
      total_pnl: 0.0,
      gross_profit: 0.0,
      gross_loss: 0.0,
      consecutive_losses: 0,
      mcb_until_ts: 0,
      restart_count: 0,
      daily_start_balance: Config.ACCOUNT_BALANCE_USD,
      daily_start_ts: now,
      weekly_start_balance: Config.ACCOUNT_BALANCE_USD,
      weekly_start_ts: now,
      daily_cb_until_ts: 0,
      weekly_cb_until_ts: 0,
      last_update: now,
    };
  }

  async initPersistence() {
    const ok = await this.mongo.connect();
    if (!ok) return [];
    const loaded = await this.mongo.loadState();
    if (loaded.memory) {
      this.memory = {
        ...this.memory,
        ...loaded.memory,
        restart_count: (loaded.memory.restart_count ?? 0) + 1,
      };
    }
    for (const t of loaded.openTrades) {
      if (t && t.id) {
        const remFrac = t.remaining_fraction ?? (t.tp2_hit ? 0.2 : t.tp1_hit ? 0.5 : 1.0);
        const entryQty =
          typeof t.entry_qty === 'number' && Number.isFinite(t.entry_qty) && t.entry_qty > 0
            ? t.entry_qty
            : (t.quantity ?? 0);
        const remQty =
          typeof t.remaining_qty === 'number' && Number.isFinite(t.remaining_qty)
            ? t.remaining_qty
            : entryQty * remFrac;
        const notionalUsd =
          typeof t.notional_usd === 'number' && Number.isFinite(t.notional_usd)
            ? t.notional_usd
            : entryQty * t.entry;
        this.activeTrades.set(t.id, {
          ...t,
          remaining_fraction: remFrac,
          realized_pnl: t.realized_pnl ?? 0,
          entry_qty: entryQty,
          remaining_qty: remQty,
          notional_usd: notionalUsd,
        });
      }
    }
    if (loaded.observations.length) {
      this.observations = loaded.observations.slice(0, 200);
    }
    if (loaded.rejections.length) {
      this.rejections = loaded.rejections.slice(0, 500);
    }
    if (loaded.signalFeed.length) {
      this.signalFeed = loaded.signalFeed
        .slice()
        .sort((a, b) => b.fired_at - a.fired_at)
        .slice(0, 15);
    }
    await this.mongo.saveMemory(this.memory);
    return loaded.autopsyRecords;
  }

  syncMemory() {
    this.memory.last_update = Math.floor(Date.now() / 1000);
    void this.mongo.saveMemory(this.memory);
  }

  saveTrade(trade: ActiveTrade) {
    void this.mongo.saveTrade(trade);
  }

  upsertSignalFeed(item: SignalFeedItem) {
    const idx = this.signalFeed.findIndex((s) => s.signal_id === item.signal_id);
    if (idx >= 0) {
      this.signalFeed[idx] = { ...item };
    } else {
      this.signalFeed.unshift({ ...item });
    }
    this.signalFeed.sort((a, b) => b.fired_at - a.fired_at);
    if (this.signalFeed.length > 15) {
      this.signalFeed.length = 15;
    }
    void this.mongo.saveSignalFeedItem(item);
  }

  pushAlertEvent(ev: SignalAlertEvent) {
    const exists = this.alertEvents.some((e) => e.event_id === ev.event_id);
    if (exists) return;
    this.alertEvents.unshift(ev);
    if (this.alertEvents.length > 30) {
      this.alertEvents.length = 30;
    }
    for (const fn of this.alertListeners) {
      try {
        fn(ev);
      } catch {
        // isolate subscriber callback failures
      }
    }
  }

  subscribeAlerts(fn: AlertListener): () => void {
    this.alertListeners.add(fn);
    return () => {
      this.alertListeners.delete(fn);
    };
  }

  addObservation(obs: Omit<ObservationRecord, 'time'>) {
    const timeStr = new Date(obs.timestamp * 1000).toISOString().replace('T', ' ').slice(0, 19);
    const full: ObservationRecord = { ...obs, time: timeStr };
    this.observations.unshift(full);
    if (this.observations.length > 200) this.observations.length = 200;
    void this.mongo.saveObservation(full);
  }

  addRejection(rej: Omit<RejectedRecord, 'time'>) {
    const timeStr = new Date(rej.timestamp * 1000).toISOString().replace('T', ' ').slice(0, 19);
    const full: RejectedRecord = { ...rej, time: timeStr };
    this.rejections.unshift(full);
    if (this.rejections.length > 500) this.rejections.length = 500;
    this.memory.rejected_signals_count += 1;
    this.syncMemory();
    void this.mongo.saveRejection(full);
  }

  getRejectionFunnel(hours = 24, limit = 12) {
    const since = Math.floor(Date.now() / 1000) - hours * 3600;
    const recent = this.rejections.filter((r) => r.timestamp >= since);
    const gateCounts = new Map<string, number>();
    const reasonCounts = new Map<string, number>();

    for (const r of recent) {
      const g = r.gate || 'Engine';
      gateCounts.set(g, (gateCounts.get(g) ?? 0) + 1);
      const reasonShort = (r.reason || '').slice(0, 52);
      reasonCounts.set(reasonShort, (reasonCounts.get(reasonShort) ?? 0) + 1);
    }

    const gates = Array.from(gateCounts.entries())
      .map(([gate, count]) => ({ gate, count }))
      .sort((a, b) => b.count - a.count)
      .slice(0, limit);

    const reasons = Array.from(reasonCounts.entries())
      .map(([reason, count]) => ({ reason, count }))
      .sort((a, b) => b.count - a.count)
      .slice(0, limit);

    return { hours, gates, reasons };
  }

  resetCircuitBreakers() {
    this.memory.consecutive_losses = 0;
    this.memory.mcb_until_ts = 0;
    this.memory.daily_cb_until_ts = 0;
    this.memory.weekly_cb_until_ts = 0;
    this.syncMemory();
  }
}
