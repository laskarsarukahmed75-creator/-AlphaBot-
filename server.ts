import crypto from 'node:crypto';
import express, { NextFunction, Request, Response } from 'express';
import { AuthenticatedRequest, AuthBillingService } from './src/authBilling.js';
import { Config } from './src/config.js';
import { renderDashboardHtml } from './src/dashboard.js';
import { AlphaBotOrchestrator } from './src/orchestrator.js';
import { AssetSymbol } from './src/types.js';

const orchestrator = new AlphaBotOrchestrator();
const authBilling = new AuthBillingService(orchestrator.store.mongo);
const app = express();

app.set('trust proxy', 1);

app.use((req: Request, res: Response, next: NextFunction) => {
  if (req.path === '/api/billing/webhook') {
    next();
    return;
  }
  express.json()(req, res, next);
});
app.use(express.urlencoded({ extended: false }));

function tokenOk(token: unknown): boolean {
  if (!Config.DASHBOARD_TOKEN) return true;
  const a = Buffer.from(String(token ?? ''), 'utf8');
  const b = Buffer.from(Config.DASHBOARD_TOKEN, 'utf8');
  if (a.length !== b.length) return false;
  return crypto.timingSafeEqual(a, b);
}

app.get('/health', (_req: Request, res: Response) => {
  res.status(200).json({
    status: 'ok',
    version: Config.VERSION,
    uptime_s: Math.max(0, Math.floor(Date.now() / 1000) - orchestrator.startTime),
  });
});

authBilling.registerRoutes(app);

app.get('/', async (req: AuthenticatedRequest, res: Response) => {
  const user = req.authUser;
  if (!user) {
    const claimed = await authBilling.hasClaimedAdmin();
    res.status(200).type('html').send(authBilling.renderAuthPage({ showSetup: !claimed }));
    return;
  }
  if (!authBilling.isSubscriptionActive(user)) {
    res.status(200).type('html').send(authBilling.renderSubscribePage(user));
    return;
  }
  res.status(200).type('html').send(
    renderDashboardHtml(orchestrator, {
      email: user.email,
      role: user.role,
      subscriptionExpiresAt: user.subscriptionExpiresAt,
    }),
  );
});

app.get('/api/state', authBilling.requireActiveSubscriber, (_req: Request, res: Response) => {
  const mem = orchestrator.store.memory;
  const trades = Array.from(orchestrator.store.activeTrades.values());
  const wins = mem.total_wins;
  const losses = mem.total_losses;
  const closedTotal = Math.max(mem.total_trades_closed, wins + losses);
  const winPct = closedTotal > 0 ? Math.round((wins / closedTotal) * 1000) / 10 : 0.0;
  const lossPct = closedTotal > 0 ? Math.round((losses / closedTotal) * 1000) / 10 : 0.0;

  res.json({
    version: Config.VERSION,
    owner: Config.OWNER_NAME,
    uptime_s: Math.max(0, Math.floor(Date.now() / 1000) - orchestrator.startTime),
    active_assets: Config.ASSETS,
    stream: orchestrator.getStreamStatus(),
    precisions: orchestrator.symbolPrecisions,
    assets: orchestrator.assetState,
    active_trades: trades,
    signal_feed: orchestrator.store.signalFeed,
    alert_events: orchestrator.store.alertEvents,
    pending: orchestrator.store.pendingSignals.size,
    radar: orchestrator.radar(),
    circuit_breakers: {
      mcb: orchestrator.isMcbTripped(),
      daily: orchestrator.isDailyCbActive(),
      weekly: orchestrator.isWeeklyCbActive(),
    },
    performance: {
      wins,
      losses,
      closed_trades: closedTotal,
      win_pct: winPct,
      loss_pct: lossPct,
    },
    memory: {
      accepted_signals_count: mem.accepted_signals_count,
      rejected_signals_count: mem.rejected_signals_count,
      total_trades_closed: mem.total_trades_closed,
      total_wins: mem.total_wins,
      total_losses: mem.total_losses,
      total_pnl: mem.total_pnl,
    },
  });
});

app.get('/api/signals', authBilling.requireActiveSubscriber, (_req: Request, res: Response) => {
  res.json({
    signal_feed: orchestrator.store.signalFeed,
    alert_events: orchestrator.store.alertEvents,
  });
});

app.get('/api/alerts/stream', authBilling.requireActiveSubscriber, (req: Request, res: Response) => {
  res.writeHead(200, {
    'Content-Type': 'text/event-stream; charset=utf-8',
    'Cache-Control': 'no-cache, no-transform',
    Connection: 'keep-alive',
    'X-Accel-Buffering': 'no',
  });
  res.flushHeaders?.();

  const helloPayload = JSON.stringify({
    alert_events: orchestrator.store.alertEvents,
    signal_feed: orchestrator.store.signalFeed,
  });
  res.write(`event: hello\ndata: ${helloPayload}\n\n`);

  const unsubscribe = orchestrator.store.subscribeAlerts((ev) => {
    try {
      res.write(`event: alert\ndata: ${JSON.stringify(ev)}\n\n`);
    } catch {
      // client closed
    }
  });

  const keepAlive = setInterval(() => {
    try {
      res.write(': ping\n\n');
    } catch {
      // ignore
    }
  }, 20_000);

  req.on('close', () => {
    clearInterval(keepAlive);
    unsubscribe();
  });
});

app.get('/api/diagnostics', authBilling.requireActiveSubscriber, (_req: Request, res: Response) => {
  res.json({
    funnel_24h: orchestrator.store.getRejectionFunnel(24),
    radar: orchestrator.radar(),
  });
});

app.get(['/api/autopsy', '/autopsy.csv'], authBilling.requireActiveSubscriber, (req: Request, res: Response) => {
  if (!orchestrator.autopsy) {
    res.status(404).json({ enabled: false, note: 'Trade Autopsy disabled (AUTOPSY_ENABLED=false)' });
    return;
  }
  const daysRaw = Number(req.query.days ?? 0);
  const days = Number.isFinite(daysRaw) && daysRaw > 0 ? daysRaw : null;
  if (req.path === '/api/autopsy') {
    res.json(orchestrator.autopsy.summary(days));
  } else {
    const csv = orchestrator.autopsy.exportCsv(days);
    res
      .status(200)
      .setHeader('Content-Type', 'text/csv; charset=utf-8')
      .setHeader('Content-Disposition', 'attachment; filename=trade_autopsy.csv')
      .send(csv);
  }
});

app.get(['/backtest', '/backtest/result'], authBilling.requireAdmin, (req: Request, res: Response) => {
  if (Config.DASHBOARD_TOKEN && !tokenOk(req.query.token)) {
    res.status(403).json({ error: 'token required (?token=...)' });
    return;
  }
  if (req.path === '/backtest/result') {
    res.json(orchestrator.backtestState);
    return;
  }
  const symbol = String(req.query.symbol ?? Config.ASSETS[0] ?? 'BTCUSDT').toUpperCase();
  if (!Config.BACKTEST_SYMBOLS.includes(symbol as AssetSymbol)) {
    res.status(400).json({ error: `symbol must be one of ${JSON.stringify(Config.BACKTEST_SYMBOLS)}` });
    return;
  }
  const daysNum = parseInt(String(req.query.days ?? '180'), 10);
  const days = Math.max(30, Math.min(365, Number.isFinite(daysNum) ? daysNum : 180));
  const started = orchestrator.runImpulseBacktest(symbol, days);
  res.json({
    status: started ? 'started' : 'already_running',
    result_url: '/backtest/result',
  });
});

app.get('/rejections', authBilling.requireActiveSubscriber, (_req: Request, res: Response) => {
  res.json(
    orchestrator.store.rejections.slice(0, 50).map((r) => ({
      time: r.time,
      asset: r.asset,
      price: r.price,
      score: r.score,
      reason: r.reason,
      gate: r.gate,
      regime: r.regime,
      status: r.status,
    })),
  );
});

app.get('/observations', authBilling.requireActiveSubscriber, (_req: Request, res: Response) => {
  res.json(orchestrator.store.observations.slice(0, 50));
});

app.get(['/reset_mcb', '/close_trade'], authBilling.requireAdmin, (_req: Request, res: Response) => {
  res.status(405).type('text/plain').send('Yeh action sirf dashboard form (POST) se chalega.');
});

app.post('/reset_mcb', authBilling.requireAdmin, (req: Request, res: Response) => {
  if (!tokenOk(req.body?.token)) {
    res.status(403).type('text/plain').send('Forbidden: DASHBOARD_TOKEN galat hai.');
    return;
  }
  orchestrator.store.resetCircuitBreakers();
  res.redirect(303, '/');
});

app.post('/close_trade', authBilling.requireAdmin, (req: Request, res: Response) => {
  if (!tokenOk(req.body?.token)) {
    res.status(403).type('text/plain').send('Forbidden: DASHBOARD_TOKEN galat hai.');
    return;
  }
  const tid = parseInt(String(req.body?.id ?? '0'), 10);
  const trade = orchestrator.store.activeTrades.get(tid);
  if (trade) {
    const sym = trade.asset as AssetSymbol;
    const curr = orchestrator.assetState[sym]?.price ?? trade.entry;
    const rawMove = trade.direction === 'BUY' ? curr - trade.entry : trade.entry - curr;
    orchestrator.closeTrade(tid, curr, rawMove, 'ManualDashboardClose');
  }
  res.redirect(303, '/');
});

app.use((_req: Request, res: Response) => {
  res.status(404).json({ error: 'Not found' });
});

const port = Number(process.env.PORT || 3000);
app.listen(port, '0.0.0.0', () => {
  console.log(`🌐 AlphaBot v11.0 PRO listening on http://0.0.0.0:${port}`);
  void orchestrator.start();
});
