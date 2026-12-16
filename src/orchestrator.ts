import { TradeAutopsy } from './autopsy.js';
import { ImpulseBacktester } from './backtester.js';
import { Config } from './config.js';
import {
  createExchangeProvider,
  ExchangeProvider,
  getFallbackPrecision,
  quantizeToStep,
  RealtimeTickEvent,
  StreamStatus,
} from './exchange/index.js';
import { htfBiasScore, isCounterTrend, scanCandles } from './impulseEngine.js';
import {
  calcAdx,
  calcAtr,
  calcEma,
  calcRsi,
  extractPivotsAndSR,
  getIstSession,
} from './indicators.js';
import { planSmartSL } from './smartSl.js';
import { InMemoryStore } from './store.js';
import { notifyTradeEvent } from './telegram.js';
import {
  ActiveTrade,
  AssetState,
  AssetSymbol,
  Candle,
  Direction,
  ImpulseScanResult,
  SignalAlertEventType,
  SignalFeedStatus,
  SymbolPrecision,
} from './types.js';

function initAssetRecord<T>(factory: (sym: AssetSymbol) => T): Record<AssetSymbol, T> {
  const rec: Record<AssetSymbol, T> = {};
  for (const sym of Config.ASSETS) {
    rec[sym] = factory(sym);
  }
  return rec;
}

export class AlphaBotOrchestrator {
  readonly startTime = Math.floor(Date.now() / 1000);
  readonly store = new InMemoryStore();
  readonly autopsy = Config.AUTOPSY_ENABLED ? new TradeAutopsy() : null;
  readonly backtester = new ImpulseBacktester();
  readonly exchange: ExchangeProvider = createExchangeProvider();

  symbolPrecisions: Record<AssetSymbol, SymbolPrecision> = initAssetRecord((sym) => getFallbackPrecision(sym));

  candles: Record<number, Record<AssetSymbol, Candle[]>> = {
    300: initAssetRecord(() => []),
    900: initAssetRecord(() => []),
    3600: initAssetRecord(() => []),
  };

  assetState: Record<AssetSymbol, AssetState> = initAssetRecord(() => this.defaultAssetState());
  radarScans: Record<AssetSymbol, Record<string, ImpulseScanResult>> = initAssetRecord(() => ({}));
  radarNotes: Record<AssetSymbol, { ts: number; text: string } | null> = initAssetRecord(() => null);
  radarActive: Record<
    AssetSymbol,
    { direction: string; kind: string; stage: string; strength: number; ts: number } | null
  > = initAssetRecord(() => null);

  fearGreed: number | string = 'N/A';
  backtestState: { running: boolean; results: unknown; error: string } = {
    running: false,
    results: {},
    error: '',
  };

  private oiHistory: Record<AssetSymbol, number[]> = initAssetRecord(() => []);
  private lastEvaluated15mTs: Record<AssetSymbol, number> = initAssetRecord(() => 0);
  private lastEvaluated5mTs: Record<AssetSymbol, number> = initAssetRecord(() => 0);
  private lastAssetSignalTs: Record<AssetSymbol, number> = initAssetRecord(() => 0);
  private pollTimer: NodeJS.Timeout | null = null;
  private fngTimer: NodeJS.Timeout | null = null;

  private defaultAssetState(): AssetState {
    return {
      price: 0,
      trend: 'NEUTRAL',
      htf_trend: 'NEUTRAL',
      volume_ratio: 1.0,
      rsi: 50.0,
      adx: 20.0,
      volatility: 0.01,
      news_sentiment: 0,
      neutral_pattern: 'None',
      absorption_score: 0,
      absorption_dir: '',
      oi_quadrant: '⚪ Neutral',
      funding_rate: 0.0,
      ob_imbalance: 1.0,
      cvd: 0.0,
    };
  }

  getStreamStatus(): StreamStatus {
    return this.exchange.getStreamStatus();
  }

  getSymbolPrecision(asset: string): SymbolPrecision {
    return this.symbolPrecisions[asset] ?? getFallbackPrecision(asset);
  }

  async start() {
    if (this.autopsy) {
      this.autopsy.setPersistenceCallback((rec) => {
        void this.store.mongo.saveAutopsy(rec);
      });
    }
    const restoredAutopsy = await this.store.initPersistence();
    if (this.autopsy && restoredAutopsy.length) {
      this.autopsy.restoreRecords(restoredAutopsy);
    }

    try {
      this.symbolPrecisions = await this.exchange.fetchSymbolPrecisions(Config.ASSETS);
    } catch {
      // Keep safe fallback precisions on exchange info failure
    }

    await this.refreshAllAssets();
    await this.refreshFearGreed();

    this.exchange.startRealtimeStream(Config.ASSETS, {
      onTick: (ev) => this.handleRealtimeTick(ev),
    });

    this.pollTimer = setInterval(() => {
      void this.refreshAllAssets();
    }, 30_000);

    this.fngTimer = setInterval(() => {
      void this.refreshFearGreed();
    }, 300_000);
  }

  stop() {
    this.exchange.stopRealtimeStream();
    if (this.pollTimer) clearInterval(this.pollTimer);
    if (this.fngTimer) clearInterval(this.fngTimer);
  }

  private handleRealtimeTick(ev: RealtimeTickEvent) {
    const sym = ev.symbol.toUpperCase();
    const st = this.assetState[sym];
    if (!st || !Number.isFinite(ev.price) || ev.price <= 0) return;

    st.price = ev.price;
    if (ev.obImbalance !== undefined && Number.isFinite(ev.obImbalance) && ev.obImbalance > 0) {
      st.ob_imbalance = ev.obImbalance;
    }

    this.autopsy?.feedTick(sym, ev.price);
    this.updateActiveTrades(sym, ev.price);
  }

  async refreshFearGreed() {
    try {
      const resp = await fetch('https://api.alternative.me/fng/?limit=1', {
        signal: AbortSignal.timeout(5000),
      });
      if (!resp.ok) return;
      const json = (await resp.json()) as { data?: Array<{ value?: string }> };
      const val = Number(json.data?.[0]?.value);
      if (Number.isFinite(val)) this.fearGreed = val;
    } catch {
      // ignore network error
    }
  }

  async refreshAllAssets() {
    await Promise.all(Config.ASSETS.map((asset) => this.refreshAsset(asset)));
  }

  private async refreshAsset(asset: AssetSymbol) {
    try {
      const [c5, c15, c1h, livePx, obRat, cvd, fut] = await Promise.all([
        this.exchange.fetchKlines(asset, '5m', 120),
        this.exchange.fetchKlines(asset, '15m', 160),
        this.exchange.fetchKlines(asset, '1h', 160),
        this.exchange.fetchLivePrice(asset),
        this.exchange.fetchOrderBookImbalance(asset),
        this.exchange.fetchRecentCvd(asset),
        this.exchange.fetchFuturesMetrics(asset),
      ]);

      if (c5.length) this.candles[300][asset] = c5;
      if (c15.length) this.candles[900][asset] = c15;
      if (c1h.length) this.candles[3600][asset] = c1h;

      const price = livePx ?? c15[c15.length - 1]?.close ?? this.assetState[asset].price;
      if (!price) return;

      const st = this.assetState[asset];
      st.price = price;
      st.ob_imbalance = obRat;
      st.cvd = cvd;
      st.funding_rate = fut.funding;

      if (fut.oi !== null) {
        const hist = this.oiHistory[asset];
        hist.push(fut.oi);
        if (hist.length > 12) hist.shift();
      }

      const closes15 = c15.map((c) => c.close);
      const closes1h = c1h.map((c) => c.close);

      if (closes15.length >= 50) {
        const e20 = calcEma(closes15, 20);
        const e50 = calcEma(closes15, 50);
        if (e20.length && e50.length) {
          st.trend = e20[e20.length - 1] > e50[e50.length - 1] ? 'BULLISH' : 'BEARISH';
        }
        st.rsi = calcRsi(closes15, 14);
        st.adx = calcAdx(c15, 14);
        const atr15 = calcAtr(c15, 14);
        if (atr15 > 0) {
          st.volatility = Math.round((atr15 / price) * 100 * 1000) / 1000;
        }
        const vols = c15.slice(-20).map((c) => c.volume);
        const volMa = vols.reduce((a, b) => a + b, 0) / vols.length;
        const lastVol = c15[c15.length - 1].volume;
        st.volume_ratio = volMa > 0 ? Math.round((lastVol / volMa) * 100) / 100 : 1.0;
      }

      if (closes1h.length >= 50) {
        const e20_1h = calcEma(closes1h, 20);
        const e50_1h = calcEma(closes1h, 50);
        if (e20_1h.length && e50_1h.length) {
          st.htf_trend = e20_1h[e20_1h.length - 1] > e50_1h[e50_1h.length - 1] ? 'BULLISH' : 'BEARISH';
        }
      }

      const last15 = c15[c15.length - 1];
      const priceChg = last15 ? last15.close - last15.open : 0;
      const hist = this.oiHistory[asset];
      const oiDelta = hist.length >= 2 ? hist[hist.length - 1] - hist[hist.length - 2] : 0;
      if (oiDelta > 0 && priceChg >= 0) st.oi_quadrant = '🟢 New Longs';
      else if (oiDelta < 0 && priceChg >= 0) st.oi_quadrant = '⚠️ Short Covering';
      else if (oiDelta > 0 && priceChg < 0) st.oi_quadrant = '🔴 New Shorts';
      else if (oiDelta < 0 && priceChg < 0) st.oi_quadrant = '⚠️ Long Liq';
      else st.oi_quadrant = '⚪ Neutral';

      let absScore = 0;
      let absDir = '';
      if (oiDelta > 0 && cvd > 0) {
        absScore += 45;
        absDir = 'BUY';
      } else if (oiDelta < 0 && cvd < 0) {
        absScore += 45;
        absDir = 'SELL';
      } else if (cvd > 0) {
        absScore += 25;
        absDir = 'BUY';
      } else if (cvd < 0) {
        absScore += 25;
        absDir = 'SELL';
      }
      if (absScore < 30) absDir = '';
      st.absorption_score = Math.min(100, Math.max(0, absScore));
      st.absorption_dir = absDir;

      const atr5 = calcAtr(c5, 14);
      const last5 = c5[c5.length - 1];
      if (c5.length >= 30 && atr5 > 0) {
        const s5 = scanCandles(c5.slice(-80), atr5, 300);
        this.radarScans[asset]['5m'] = s5;
        if (last5 && last5.timestamp > this.lastEvaluated5mTs[asset]) {
          this.lastEvaluated5mTs[asset] = last5.timestamp;
          if (s5.impulse && s5.direction) {
            this.handleFastImpulse(asset, price, s5, c5, c15, c1h, atr5);
          }
        }
      }

      const atr15 = calcAtr(c15, 14);
      if (c15.length >= 30 && atr15 > 0) {
        const s15 = scanCandles(c15.slice(-80), atr15, 900);
        this.radarScans[asset]['15m'] = s15;
        if (s15.impulse && s15.direction && s15.strength >= Config.IMPULSE_MIN_STRENGTH) {
          this.radarActive[asset] = {
            direction: s15.direction,
            kind: s15.kind,
            stage: 'NEW',
            strength: s15.strength,
            ts: Math.floor(Date.now() / 1000),
          };
          this.radarNotes[asset] = {
            ts: Math.floor(Date.now() / 1000),
            text: `${s15.kind} ${s15.direction} detected on 15m | strength ${s15.strength}`,
          };
        }
      }

      // Feed active trades & autopsy
      this.autopsy?.feedTick(asset, price);
      this.updateActiveTrades(asset, price);

      // Evaluate new 15m close once per candle timestamp
      if (last15 && last15.timestamp > this.lastEvaluated15mTs[asset]) {
        this.lastEvaluated15mTs[asset] = last15.timestamp;
        this.evaluate15mBar(asset, price, c15, c1h);
      }
    } catch {
      // Keep previous cached values on transient fetch failure
    }
  }

  private canOpenTrade(asset: AssetSymbol): { ok: boolean; reason: string } {
    const [mcb] = this.isMcbTripped();
    const [dcb] = this.isDailyCbActive();
    const [wcb] = this.isWeeklyCbActive();
    if (mcb || dcb || wcb) return { ok: false, reason: 'Circuit Breaker Active' };
    if (this.store.activeTrades.size >= Config.MAX_OPEN_TRADES) {
      return { ok: false, reason: `Max open trades (${Config.MAX_OPEN_TRADES}) reached` };
    }
    const perAsset = Array.from(this.store.activeTrades.values()).filter((t) => t.asset === asset).length;
    if (perAsset >= Config.MAX_TRADES_PER_ASSET) {
      return { ok: false, reason: `Open trade already active for ${asset}` };
    }
    const now = Math.floor(Date.now() / 1000);
    if (now - this.lastAssetSignalTs[asset] < Config.ASSET_COOLDOWN_HOURS * 3600) {
      return { ok: false, reason: 'Asset cooldown active' };
    }
    return { ok: true, reason: 'OK' };
  }

  private handleFastImpulse(
    asset: AssetSymbol,
    price: number,
    s5: ImpulseScanResult,
    c5: Candle[],
    c15: Candle[],
    c1h: Candle[],
    atr5: number,
  ) {
    if (!Config.FAST_TRACK_ENABLED || !s5.direction) return;
    const nowTs = Math.floor(Date.now() / 1000);
    const session = getIstSession();
    const st = this.assetState[asset];

    // 1) Block FAST in DEAD_ZONE where historical expectancy was -0.43R
    if (Config.BLOCK_DEAD_ZONE_FAST && session.name === 'DEAD_ZONE') {
      this.radarNotes[asset] = { ts: nowTs, text: `FAST ${s5.direction} blocked in DEAD_ZONE` };
      this.store.addRejection({
        timestamp: nowTs,
        asset,
        price,
        score: Math.round(s5.strength),
        reason: 'FAST blocked in DEAD_ZONE session',
        gate: 'SessionGuard',
        regime: 'FAST',
        status: 'REJECTED',
        direction: s5.direction,
      });
      return;
    }

    // 2) Require high strength & non-chop ADX
    if (s5.strength < Config.IMPULSE_IMMEDIATE_MIN_STRENGTH) {
      this.radarNotes[asset] = {
        ts: nowTs,
        text: `FAST ${s5.direction} weak strength ${s5.strength} < ${Config.IMPULSE_IMMEDIATE_MIN_STRENGTH}`,
      };
      return;
    }
    if (st.adx < Config.CHOP_ADX_MIN) {
      this.store.addRejection({
        timestamp: nowTs,
        asset,
        price,
        score: Math.round(s5.strength),
        reason: `FAST Chop Filter: ADX ${st.adx} < ${Config.CHOP_ADX_MIN}`,
        gate: 'FastChopGuard',
        regime: 'FAST',
        status: 'REJECTED',
        direction: s5.direction,
      });
      return;
    }

    // 3) Require HTF (1h + 15m) alignment — block counter-trend FAST impulses
    const closes1h = c1h.slice(-150).map((c) => c.close);
    if (closes1h.length >= 55) {
      const e20_1h = calcEma(closes1h, 20).slice(-1)[0];
      const e50_1h = calcEma(closes1h, 50).slice(-1)[0];
      const bias = htfBiasScore(price, e20_1h, e50_1h);
      const counter = isCounterTrend(s5.direction, bias);
      if (counter && !Config.FAST_ALLOW_COUNTER_TREND) {
        this.store.addRejection({
          timestamp: nowTs,
          asset,
          price,
          score: Math.round(s5.strength),
          reason: `FAST Counter-Trend blocked (bias=${bias})`,
          gate: 'FastHTFGuard',
          regime: 'FAST',
          status: 'REJECTED',
          direction: s5.direction,
        });
        return;
      }
      if (Config.FAST_REQUIRE_HTF_ALIGN && ((s5.direction === 'BUY' && st.htf_trend !== 'BULLISH') || (s5.direction === 'SELL' && st.htf_trend !== 'BEARISH'))) {
        this.store.addRejection({
          timestamp: nowTs,
          asset,
          price,
          score: Math.round(s5.strength),
          reason: `FAST 1h Trend mismatch (${st.htf_trend})`,
          gate: 'FastHTFGuard',
          regime: 'FAST',
          status: 'REJECTED',
          direction: s5.direction,
        });
        return;
      }
    }

    // 4) CVD confirmation for FAST
    if ((s5.direction === 'BUY' && st.cvd <= 0) || (s5.direction === 'SELL' && st.cvd >= 0)) {
      this.store.addRejection({
        timestamp: nowTs,
        asset,
        price,
        score: Math.round(s5.strength),
        reason: `FAST CVD mismatch (cvd=${st.cvd})`,
        gate: 'FastCVDGuard',
        regime: 'FAST',
        status: 'REJECTED',
        direction: s5.direction,
      });
      return;
    }

    this.radarActive[asset] = {
      direction: s5.direction,
      kind: s5.kind,
      stage: 'NEW',
      strength: s5.strength,
      ts: nowTs,
    };
    this.radarNotes[asset] = {
      ts: nowTs,
      text: `${s5.kind} ${s5.direction} verified on 5m | strength ${s5.strength}`,
    };

    if (nowTs - this.lastAssetSignalTs[asset] < Config.FAST_ASSET_COOLDOWN_SECONDS) {
      return;
    }

    const atr15 = calcAtr(c15, 14) || atr5 * 2;
    this.tryOpenTrade(asset, s5.direction, price, Math.round(s5.strength), 'FAST', 'FAST', c15, c5, atr15, session.name);
  }

  private evaluate15mBar(asset: AssetSymbol, price: number, c15: Candle[], c1h: Candle[]) {
    if (c15.length < 55 || c1h.length < 55) return;
    const closes15 = c15.slice(-150).map((c) => c.close);
    const closes1h = c1h.slice(-150).map((c) => c.close);
    const e20_15 = calcEma(closes15, 20).slice(-1)[0];
    const e50_15 = calcEma(closes15, 50).slice(-1)[0];
    const e20_1h = calcEma(closes1h, 20).slice(-1)[0];
    const e50_1h = calcEma(closes1h, 50).slice(-1)[0];
    const rsi15 = calcRsi(closes15, 14);
    const atr15 = calcAtr(c15, 14) || price * 0.008;
    const volMa = c15.slice(-20).reduce((s, c) => s + c.volume, 0) / 20;
    const lastVol = c15[c15.length - 1].volume;
    const volExpansion = volMa > 0 && lastVol > volMa * Config.VOLUME_EXPANSION_RATIO;
    const session = getIstSession();

    const nowTs = Math.floor(Date.now() / 1000);
    const st = this.assetState[asset];
    const regime =
      volExpansion && (rsi15 >= Config.PARABOLIC_RSI_THRESHOLD || rsi15 <= 100 - Config.PARABOLIC_RSI_THRESHOLD)
        ? 'MOMENTUM'
        : 'RANGE';

    if (st.adx < Config.CHOP_ADX_MIN && !volExpansion) {
      this.store.addObservation({
        asset,
        timestamp: nowTs,
        price,
        direction: 'NONE',
        score: 0,
        status: 'NO SETUP',
        reason: `Chop Filter: ADX ${st.adx} < ${Config.CHOP_ADX_MIN}`,
        breakdown: { Session: session.name, Regime: regime, ADX: st.adx },
      });
      this.store.addRejection({
        timestamp: nowTs,
        asset,
        price,
        score: 0,
        reason: `NO SETUP: ADX ${st.adx} < ${Config.CHOP_ADX_MIN}`,
        gate: 'ChopADX',
        regime,
        status: 'NO SETUP',
        direction: '',
      });
      return;
    }

    if (regime === 'RANGE' && !volExpansion && Math.abs(price - e20_15) <= Config.ATR_NOISE_MULTIPLIER * atr15) {
      this.store.addObservation({
        asset,
        timestamp: nowTs,
        price,
        direction: 'NONE',
        score: 0,
        status: 'NO SETUP',
        reason: 'Chop Zone: Near EMA20',
        breakdown: { Session: session.name, Regime: regime },
      });
      this.store.addRejection({
        timestamp: nowTs,
        asset,
        price,
        score: 0,
        reason: 'NO SETUP: Chop Zone: Near EMA20',
        gate: 'Engine',
        regime,
        status: 'NO SETUP',
        direction: '',
      });
      return;
    }

    const bull15 = e20_15 > e50_15;
    const bull1h = e20_1h > e50_1h;
    let direction: Direction | null = null;
    let trendScore = 0;

    if (bull15 && bull1h && rsi15 >= 52) {
      direction = 'BUY';
      trendScore = 22;
    } else if (!bull15 && !bull1h && rsi15 <= 48) {
      direction = 'SELL';
      trendScore = 22;
    } else if (price < e20_15 && price < e50_15 && closes1h[closes1h.length - 1] < e20_1h && rsi15 <= 44) {
      direction = 'SELL';
      trendScore = 20;
    } else if (price > e20_15 && price > e50_15 && closes1h[closes1h.length - 1] > e20_1h && rsi15 >= 56) {
      direction = 'BUY';
      trendScore = 20;
    }

    if (!direction) {
      this.store.addObservation({
        asset,
        timestamp: nowTs,
        price,
        direction: 'NONE',
        score: 0,
        status: 'NO SETUP',
        reason: 'MTF Trend Conflict',
        breakdown: { Session: session.name, Regime: regime },
      });
      this.store.addRejection({
        timestamp: nowTs,
        asset,
        price,
        score: 0,
        reason: 'NO SETUP: MTF Trend Conflict',
        gate: 'Engine',
        regime,
        status: 'NO SETUP',
        direction: '',
      });
      return;
    }

    const { support, resistance } = extractPivotsAndSR(c15, price);
    const nearestSup = support.length ? Math.max(...support) : null;
    const nearestRes = resistance.length ? Math.min(...resistance) : null;
    let locScore = 0;
    if (direction === 'BUY' && nearestSup && Math.abs(price - nearestSup) <= 1.8 * atr15) locScore += 14;
    if (direction === 'SELL' && nearestRes && Math.abs(price - nearestRes) <= 1.8 * atr15) locScore += 14;
    if (volExpansion) locScore += 10;

    const obScore =
      (direction === 'BUY' && st.ob_imbalance >= Config.OB_BULL_IMBALANCE) ||
      (direction === 'SELL' && st.ob_imbalance <= Config.OB_BEAR_IMBALANCE)
        ? 14
        : 4;
    const cvdScore = (direction === 'BUY' && st.cvd > 0) || (direction === 'SELL' && st.cvd < 0) ? 14 : 0;
    const sessionDelta = session.mod > 0 ? 5 : session.mod; // properly apply DEAD_ZONE -5 penalty

    const score = Math.min(100, Math.max(0, trendScore + locScore + obScore + cvdScore + sessionDelta));
    const minRequired = session.name === 'DEAD_ZONE' ? Config.DEAD_ZONE_MIN_SCORE : Config.MIN_SCORE_FOR_SIGNAL;

    const status =
      score >= Config.SCORE_EXTREME
        ? 'EXTREME'
        : score >= Config.SCORE_HIGH
          ? 'HIGH'
          : score >= Config.SCORE_VALID
            ? 'VALID'
            : score >= Config.SCORE_WATCH
              ? 'WATCH'
              : 'NO SETUP';

    const reason = `${regime} (${session.name}) | Trend=${trendScore} Loc=${locScore} OB=${obScore} CVD=${cvdScore} | RSI=${rsi15.toFixed(1)}`;
    this.store.addObservation({
      asset,
      timestamp: nowTs,
      price,
      direction,
      score,
      status,
      reason,
      breakdown: { Session: session.name, Regime: regime, Trend: trendScore, Location: locScore },
    });

    if (score < minRequired) {
      this.store.addRejection({
        timestamp: nowTs,
        asset,
        price,
        score,
        reason: `${session.name === 'DEAD_ZONE' ? 'DEAD_ZONE' : status}: Score ${score} < ${minRequired}`,
        gate: session.name === 'DEAD_ZONE' ? 'DeadZoneGate' : 'Engine',
        regime,
        status: 'REJECTED',
        direction,
      });
      return;
    }

    if (!this.radarNotes[asset]) {
      this.radarNotes[asset] = {
        ts: nowTs,
        text: `${direction} ${status} (${score}/100) evaluated on 15m`,
      };
    }

    this.tryOpenTrade(
      asset,
      direction,
      price,
      score,
      regime,
      '15M',
      c15,
      this.candles[300][asset],
      atr15,
      session.name,
    );
  }

  private tryOpenTrade(
    asset: AssetSymbol,
    direction: Direction,
    price: number,
    score: number,
    regime: string,
    source: string,
    c15: Candle[],
    c5: Candle[],
    atr15: number,
    sessionName: string,
  ) {
    const gate = this.canOpenTrade(asset);
    const nowTs = Math.floor(Date.now() / 1000);
    if (!gate.ok) {
      this.store.addRejection({
        timestamp: nowTs,
        asset,
        price,
        score,
        reason: gate.reason,
        gate: 'RiskGuard',
        regime,
        status: 'REJECTED',
        direction,
      });
      return;
    }

    const { support, resistance } = extractPivotsAndSR(c15, price);
    const plan = planSmartSL({
      direction,
      entry: price,
      atr: atr15,
      c15,
      c5,
      support,
      resistance,
    });
    if (!plan.ok) {
      this.store.addRejection({
        timestamp: nowTs,
        asset,
        price,
        score,
        reason: `SmartSL: ${plan.reason}`,
        gate: 'SmartSL',
        regime,
        status: 'REJECTED',
        direction,
      });
      return;
    }

    const equity = Math.max(100, Config.ACCOUNT_BALANCE_USD + this.store.memory.total_pnl);
    const riskUsd = (equity * Config.RISK_PER_TRADE_PCT) / 100.0;
    const rawQty = plan.risk > 0 ? riskUsd / plan.risk : 0;
    const maxQty = (equity * Config.MAX_LEVERAGE) / price;
    const rawTargetQty = Math.min(rawQty, maxQty);
    const prec = this.getSymbolPrecision(asset);
    let entryQty = quantizeToStep(rawTargetQty, prec.stepSize, prec.quantityPrecision);
    if (entryQty <= 0 && rawTargetQty > 0) {
      entryQty = Number(rawTargetQty.toFixed(Math.max(0, Math.min(8, prec.quantityPrecision + 2))));
    }
    const notionalUsd = Math.round(entryQty * price * 100) / 100;

    let tid = Date.now();
    while (this.store.activeTrades.has(tid)) tid += 1;
    const trade: ActiveTrade = {
      id: tid,
      asset,
      direction,
      entry: price,
      sl: plan.sl,
      tp: plan.tp3,
      tp1: plan.tp1,
      tp2: plan.tp2,
      tp3: plan.tp3,
      tp1_hit: false,
      tp2_hit: false,
      tp3_hit: false,
      remaining_fraction: 1.0,
      realized_pnl: 0.0,
      entry_time: nowTs,
      health: 100,
      regime,
      source,
      score,
      quantity: entryQty,
      entry_qty: entryQty,
      remaining_qty: entryQty,
      notional_usd: notionalUsd,
      risk_usd: riskUsd,
      runner: false,
      status: 'open',
    };

    this.store.activeTrades.set(tid, trade);
    this.lastAssetSignalTs[asset] = nowTs;
    this.store.memory.accepted_signals_count += 1;
    this.store.memory.total_signals_generated += 1;
    this.store.saveTrade(trade);
    this.store.syncMemory();
    this.autopsy?.registerOpen(trade, sessionName, source);
    this.emitSignalFeedEvent(trade, 'OPEN', 'LIVE ACTIVE', price);
  }

  private updateActiveTrades(asset: string, price: number) {
    for (const [tid, trade] of this.store.activeTrades.entries()) {
      if (trade.asset !== asset) continue;
      const qty = trade.quantity > 0 ? trade.quantity : 1;
      const baseEntryQty = trade.entry_qty > 0 ? trade.entry_qty : qty;
      const prec = this.getSymbolPrecision(trade.asset);
      const sign = trade.direction === 'BUY' ? 1 : -1;

      // 1) Check SL first
      const hitSl =
        (trade.direction === 'BUY' && price <= trade.sl) ||
        (trade.direction === 'SELL' && price >= trade.sl);
      if (hitSl) {
        const rawMove = sign * (trade.sl - trade.entry);
        this.closeTrade(tid, trade.sl, rawMove, trade.tp1_hit ? 'TP1_THEN_SL' : 'SL');
        continue;
      }

      // 2) TP1 (50%) -> book partial profit immediately into Gross Profit / Net PnL
      if (!trade.tp1_hit && ((trade.direction === 'BUY' && price >= trade.tp1) || (trade.direction === 'SELL' && price <= trade.tp1))) {
        trade.tp1_hit = true;
        const bookFrac = Math.min(0.5, trade.remaining_fraction);
        const tp1Pnl = sign * (trade.tp1 - trade.entry) * qty * bookFrac;
        trade.remaining_fraction = Math.max(0, trade.remaining_fraction - bookFrac);
        trade.remaining_qty = Number(
          (baseEntryQty * trade.remaining_fraction).toFixed(Math.max(0, Math.min(8, prec.quantityPrecision + 1))),
        );
        trade.realized_pnl += tp1Pnl;
        this.store.memory.gross_profit += Math.max(0, tp1Pnl);
        this.store.memory.total_pnl += tp1Pnl;
        this.store.saveTrade(trade);
        this.store.syncMemory();
        this.emitSignalFeedEvent(trade, 'TP1', 'TP1 HIT', trade.tp1);
      }

      // 3) TP2 (30%) -> book partial profit immediately into Gross Profit / Net PnL
      if (trade.tp1_hit && !trade.tp2_hit && ((trade.direction === 'BUY' && price >= trade.tp2) || (trade.direction === 'SELL' && price <= trade.tp2))) {
        trade.tp2_hit = true;
        const bookFrac = Math.min(0.3, trade.remaining_fraction);
        const tp2Pnl = sign * (trade.tp2 - trade.entry) * qty * bookFrac;
        trade.remaining_fraction = Math.max(0, trade.remaining_fraction - bookFrac);
        trade.remaining_qty = Number(
          (baseEntryQty * trade.remaining_fraction).toFixed(Math.max(0, Math.min(8, prec.quantityPrecision + 1))),
        );
        trade.realized_pnl += tp2Pnl;
        this.store.memory.gross_profit += Math.max(0, tp2Pnl);
        this.store.memory.total_pnl += tp2Pnl;
        this.store.saveTrade(trade);
        this.store.syncMemory();
        this.emitSignalFeedEvent(trade, 'TP2', 'TP2 HIT', trade.tp2);
      }

      // 4) TP3 (remaining 20%) -> immediately close trade on TP3 hit
      if (trade.tp2_hit && ((trade.direction === 'BUY' && price >= trade.tp3) || (trade.direction === 'SELL' && price <= trade.tp3))) {
        trade.tp3_hit = true;
        const rawMove = sign * (trade.tp3 - trade.entry);
        this.closeTrade(tid, trade.tp3, rawMove, 'TP3');
      }
    }
  }

  closeTrade(tid: number, exitPrice: number, rawMove: number, exitReason: string) {
    const trade = this.store.activeTrades.get(tid);
    if (!trade) return;
    const qty = trade.quantity > 0 ? trade.quantity : 1;
    const remFrac = trade.remaining_fraction ?? 1.0;
    const remainingPnl = rawMove * qty * remFrac;
    const totalTradePnl = (trade.realized_pnl ?? 0) + remainingPnl;

    this.store.activeTrades.delete(tid);

    this.store.memory.total_trades_closed += 1;
    this.store.memory.total_pnl += remainingPnl;
    if (remainingPnl >= 0) {
      this.store.memory.gross_profit += remainingPnl;
    } else {
      this.store.memory.gross_loss += Math.abs(remainingPnl);
    }

    if (totalTradePnl >= 0) {
      this.store.memory.total_wins += 1;
      this.store.memory.consecutive_losses = 0;
    } else {
      this.store.memory.total_losses += 1;
      this.store.memory.consecutive_losses += 1;
    }

    trade.status = 'closed';
    trade.exit_price = exitPrice;
    trade.pnl = totalTradePnl;
    trade.close_time = Math.floor(Date.now() / 1000);
    trade.exit_reason = exitReason;
    trade.remaining_fraction = 0;
    trade.remaining_qty = 0;
    trade.realized_pnl = totalTradePnl;

    this.store.saveTrade(trade);
    this.store.syncMemory();

    const riskUsd = trade.risk_usd > 0 ? trade.risk_usd : Math.abs(trade.entry - trade.sl) * qty;
    const realizedR = riskUsd > 0 ? totalTradePnl / riskUsd : undefined;
    this.autopsy?.closeTrade(tid, exitPrice, exitReason, realizedR);

    const isTp3 = exitReason === 'TP3';
    const isSl = exitReason === 'SL' || exitReason === 'TP1_THEN_SL';
    const feedStatus: SignalFeedStatus = isTp3 ? 'TP3 WON' : isSl ? 'SL HIT' : 'CLOSED';
    const evType: SignalAlertEventType = isTp3 ? 'TP3' : isSl ? 'SL' : 'CLOSE';
    this.emitSignalFeedEvent(trade, evType, feedStatus, exitPrice);
  }

  private emitSignalFeedEvent(
    trade: ActiveTrade,
    eventType: SignalAlertEventType,
    status: SignalFeedStatus,
    triggerPrice: number,
  ) {
    const prec = this.getSymbolPrecision(trade.asset);
    const digits = Math.max(2, Math.min(6, prec.pricePrecision));
    const fmtPx = (v: unknown) => {
      const n = Number(v);
      return Number.isFinite(n)
        ? n.toLocaleString('en-US', { minimumFractionDigits: digits, maximumFractionDigits: digits })
        : '—';
    };
    const signalId = `SIG-${trade.id}`;
    const eventId = `${trade.id}:${eventType}`;
    const nowSec = Math.floor(Date.now() / 1000);

    let message = '';
    if (eventType === 'OPEN') {
      message = `🚨 AlphaBot Alert: ${trade.direction} ${trade.asset} @ $${fmtPx(trade.entry)} | TP1: $${fmtPx(trade.tp1)} | SL: $${fmtPx(trade.sl)}`;
    } else if (eventType === 'TP1') {
      message = `🎯 TP1 HIT (50% Booked): ${trade.direction} ${trade.asset} @ $${fmtPx(trade.tp1)} | Entry: $${fmtPx(trade.entry)}`;
    } else if (eventType === 'TP2') {
      message = `🔒 TP2 HIT (80% Booked): ${trade.direction} ${trade.asset} @ $${fmtPx(trade.tp2)} | TP3: $${fmtPx(trade.tp3)}`;
    } else if (eventType === 'TP3') {
      message = `🏆 TP3 WON (100% Closed): ${trade.direction} ${trade.asset} @ $${fmtPx(trade.tp3)} | Entry: $${fmtPx(trade.entry)}`;
    } else if (eventType === 'SL') {
      message = `🛑 SL HIT (${trade.exit_reason ?? 'SL'}): ${trade.direction} ${trade.asset} @ $${fmtPx(trade.sl)} | Entry: $${fmtPx(trade.entry)}`;
    } else {
      message = `📌 Trade Closed (${trade.exit_reason ?? 'Closed'}): ${trade.direction} ${trade.asset} @ $${fmtPx(triggerPrice)}`;
    }

    this.store.upsertSignalFeed({
      signal_id: signalId,
      trade_id: trade.id,
      asset: trade.asset,
      direction: trade.direction,
      source: trade.source ?? '15M',
      regime: trade.regime,
      score: trade.score ?? 0,
      entry: trade.entry,
      sl: trade.sl,
      tp1: trade.tp1,
      tp2: trade.tp2,
      tp3: trade.tp3,
      price_precision: prec.pricePrecision,
      status,
      exit_price: trade.exit_price,
      exit_reason: trade.exit_reason,
      pnl: trade.pnl,
      fired_at: trade.entry_time,
      updated_at: nowSec,
      last_event_id: eventId,
      last_event_type: eventType,
    });

    this.store.pushAlertEvent({
      event_id: eventId,
      signal_id: signalId,
      trade_id: trade.id,
      event_type: eventType,
      asset: trade.asset,
      direction: trade.direction,
      source: trade.source ?? '15M',
      score: trade.score ?? 0,
      price: triggerPrice,
      entry: trade.entry,
      sl: trade.sl,
      tp1: trade.tp1,
      tp2: trade.tp2,
      tp3: trade.tp3,
      price_precision: prec.pricePrecision,
      ts: Date.now(),
      message,
    });

    void notifyTradeEvent(trade, eventType, triggerPrice, prec.pricePrecision);
  }

  isMcbTripped(): [boolean, number] {
    const now = Math.floor(Date.now() / 1000);
    const until = this.store.memory.mcb_until_ts;
    return until > now ? [true, Math.floor((until - now) / 60)] : [false, 0];
  }

  isDailyCbActive(): [boolean, number] {
    const now = Math.floor(Date.now() / 1000);
    const until = this.store.memory.daily_cb_until_ts;
    return until > now ? [true, Math.floor((until - now) / 60)] : [false, 0];
  }

  isWeeklyCbActive(): [boolean, number] {
    const now = Math.floor(Date.now() / 1000);
    const until = this.store.memory.weekly_cb_until_ts;
    return until > now ? [true, Math.floor((until - now) / 60)] : [false, 0];
  }

  radar() {
    const now = Math.floor(Date.now() / 1000);
    const out: Record<string, unknown> = {};
    for (const a of Config.ASSETS) {
      const act = this.radarActive[a];
      const note = this.radarNotes[a];
      out[a] = {
        scan: this.radarScans[a],
        active: act
          ? {
              direction: act.direction,
              kind: act.kind,
              stage: act.stage,
              strength: act.strength,
              age_min: Math.floor((now - act.ts) / 60),
            }
          : null,
        note: note ? { age_s: now - note.ts, text: note.text } : null,
      };
    }
    return out;
  }

  runImpulseBacktest(symbol: string, days: number): boolean {
    if (this.backtestState.running) return false;
    this.backtestState = { running: true, results: {}, error: '' };
    void (async () => {
      try {
        const res = await this.backtester.run(symbol, days);
        this.backtestState = { running: false, results: res, error: '' };
      } catch (err) {
        this.backtestState = {
          running: false,
          results: {},
          error: err instanceof Error ? err.message : String(err),
        };
      }
    })();
    return true;
  }
}
