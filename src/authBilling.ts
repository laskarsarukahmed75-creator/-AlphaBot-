import crypto from 'node:crypto';
import express, { NextFunction, Request, Response } from 'express';
import { Config } from './config.js';
import { MongoPersistence } from './mongoStore.js';

export type UserRole = 'admin' | 'subscriber';

export interface AuthUser {
  email: string;
  role: UserRole;
  subscriptionStatus: 'active' | 'inactive';
  subscriptionExpiresAt: number;
  sessionVersion: string;
  passwordHash?: string;
  createdAt: number;
  updatedAt: number;
  lastPaymentId?: string;
}

export interface PaymentRecord {
  paymentId: string;
  orderId: string;
  email: string;
  amountInr: number;
  currency: string;
  status: string;
  event: string;
  createdAt: number;
}

export interface AuthenticatedRequest extends Request {
  authUser?: AuthUser;
}

interface SessionPayload {
  email: string;
  role: UserRole;
  sid: string;
  exp: number;
}

interface LoginAttemptRecord {
  count: number;
  firstAt: number;
  blockedUntil: number;
}

const SESSION_COOKIE = 'ab_session';
const SESSION_TTL_SEC = 30 * 24 * 3600;
const SUBSCRIPTION_DAYS = 30;
const MAX_FAILED_LOGINS = 5;
const LOGIN_BLOCK_MS = 15 * 60 * 1000;
const EPHEMERAL_SESSION_SECRET = crypto.randomBytes(32).toString('hex');

function getSessionSecret(): string {
  const envSec = (process.env.SESSION_SECRET ?? '').trim();
  return envSec.length >= 16 ? envSec : EPHEMERAL_SESSION_SECRET;
}

function esc(val: unknown): string {
  return String(val ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

function normalizeEmail(raw: unknown): string | null {
  if (typeof raw !== 'string') return null;
  const email = raw.trim().toLowerCase();
  if (email.length < 5 || email.length > 160) return null;
  if (!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email)) return null;
  return email;
}

function safeTimingEqualStr(a: string, b: string): boolean {
  const da = crypto.createHash('sha256').update(a, 'utf8').digest();
  const db = crypto.createHash('sha256').update(b, 'utf8').digest();
  return crypto.timingSafeEqual(da, db);
}

export function hashPassword(password: string): string {
  const salt = crypto.randomBytes(16).toString('hex');
  const derived = crypto.scryptSync(password, salt, 64).toString('hex');
  return `${salt}:${derived}`;
}

export function verifyPassword(password: string, stored: string): boolean {
  const parts = stored.split(':');
  if (parts.length !== 2) return false;
  const [salt, hexHash] = parts;
  if (!salt || !hexHash) return false;
  try {
    const expected = Buffer.from(hexHash, 'hex');
    const actual = crypto.scryptSync(password, salt, 64);
    if (expected.length !== actual.length) return false;
    return crypto.timingSafeEqual(expected, actual);
  } catch {
    return false;
  }
}

function parseCookies(req: Request): Record<string, string> {
  const header = req.headers.cookie;
  if (!header) return {};
  const out: Record<string, string> = {};
  for (const part of header.split(';')) {
    const idx = part.indexOf('=');
    if (idx <= 0) continue;
    const key = part.slice(0, idx).trim();
    const val = part.slice(idx + 1).trim();
    if (key) {
      try {
        out[key] = decodeURIComponent(val);
      } catch {
        out[key] = val;
      }
    }
  }
  return out;
}

function signSession(payload: SessionPayload): string {
  const data = Buffer.from(JSON.stringify(payload), 'utf8').toString('base64url');
  const sig = crypto.createHmac('sha256', getSessionSecret()).update(data).digest('base64url');
  return `${data}.${sig}`;
}

function verifySignedSession(token: string): SessionPayload | null {
  const parts = token.split('.');
  if (parts.length !== 2) return null;
  const [data, sig] = parts;
  if (!data || !sig) return null;
  const expectedSig = crypto.createHmac('sha256', getSessionSecret()).update(data).digest('base64url');
  const a = Buffer.from(sig, 'utf8');
  const b = Buffer.from(expectedSig, 'utf8');
  if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) return null;
  try {
    const parsed = JSON.parse(Buffer.from(data, 'base64url').toString('utf8')) as SessionPayload;
    if (!parsed || typeof parsed.email !== 'string' || typeof parsed.sid !== 'string') return null;
    if (typeof parsed.exp !== 'number' || parsed.exp < Math.floor(Date.now() / 1000)) return null;
    if (parsed.role !== 'admin' && parsed.role !== 'subscriber') return null;
    return parsed;
  } catch {
    return null;
  }
}

function isHttpsRequest(req: Request): boolean {
  if (req.secure) return true;
  const xfProto = String(req.headers['x-forwarded-proto'] ?? '')
    .split(',')[0]
    .trim()
    .toLowerCase();
  return xfProto === 'https';
}

function setSessionCookie(req: Request, res: Response, token: string): void {
  const attrs = [
    `${SESSION_COOKIE}=${encodeURIComponent(token)}`,
    'HttpOnly',
    'Path=/',
    `Max-Age=${SESSION_TTL_SEC}`,
  ];
  if (isHttpsRequest(req)) {
    attrs.push('Secure', 'SameSite=None', 'Partitioned');
  } else {
    attrs.push('SameSite=Lax');
  }
  res.setHeader('Set-Cookie', attrs.join('; '));
}

function clearSessionCookie(req: Request, res: Response): void {
  const attrs = [`${SESSION_COOKIE}=`, 'HttpOnly', 'Path=/', 'Max-Age=0'];
  if (isHttpsRequest(req)) {
    attrs.push('Secure', 'SameSite=None', 'Partitioned');
  } else {
    attrs.push('SameSite=Lax');
  }
  res.setHeader('Set-Cookie', attrs.join('; '));
}

function verifySameOriginPost(req: Request): boolean {
  if (req.headers['x-requested-with'] === 'XMLHttpRequest') return true;
  const host = String(req.headers['x-forwarded-host'] ?? req.headers.host ?? '')
    .split(',')[0]
    .trim()
    .toLowerCase();
  if (!host) return false;
  const origin = req.headers.origin;
  if (typeof origin === 'string' && origin.length > 0) {
    try {
      return new URL(origin).host.toLowerCase() === host;
    } catch {
      return false;
    }
  }
  const referer = req.headers.referer;
  if (typeof referer === 'string' && referer.length > 0) {
    try {
      return new URL(referer).host.toLowerCase() === host;
    } catch {
      return false;
    }
  }
  return false;
}

export class AuthBillingService {
  private usersMem = new Map<string, AuthUser>();
  private paymentsMem = new Map<string, PaymentRecord>();
  private envAdminSessionVersion = '';
  private failedLogins = new Map<string, LoginAttemptRecord>();

  constructor(private readonly mongo: MongoPersistence) {}

  private hasEnvAdmin(): boolean {
    return Boolean(Config.ADMIN_EMAIL && Config.ADMIN_PASSWORD);
  }

  private getClientIp(req: Request): string {
    const raw = req.ip || req.socket.remoteAddress || 'unknown';
    return String(raw).slice(0, 64);
  }

  private checkRateLimit(ip: string): { blocked: boolean; retryMin: number } {
    const now = Date.now();
    const rec = this.failedLogins.get(ip);
    if (!rec) return { blocked: false, retryMin: 0 };
    if (rec.blockedUntil > now) {
      return { blocked: true, retryMin: Math.max(1, Math.ceil((rec.blockedUntil - now) / 60000)) };
    }
    if (now - rec.firstAt > LOGIN_BLOCK_MS) {
      this.failedLogins.delete(ip);
      return { blocked: false, retryMin: 0 };
    }
    return { blocked: false, retryMin: 0 };
  }

  private recordFailedLogin(ip: string): void {
    const now = Date.now();
    const rec = this.failedLogins.get(ip);
    if (!rec || now - rec.firstAt > LOGIN_BLOCK_MS) {
      this.failedLogins.set(ip, { count: 1, firstAt: now, blockedUntil: 0 });
      return;
    }
    rec.count += 1;
    if (rec.count >= MAX_FAILED_LOGINS) {
      rec.blockedUntil = now + LOGIN_BLOCK_MS;
    }
  }

  private clearFailedLogin(ip: string): void {
    this.failedLogins.delete(ip);
  }

  private async getUserByEmail(email: string): Promise<AuthUser | null> {
    const db = this.mongo.getDb();
    if (db) {
      try {
        const doc = await db.collection('users').findOne({ email }, { projection: { _id: 0 } });
        if (doc) {
          const user = doc as unknown as AuthUser;
          this.usersMem.set(email, user);
          return user;
        }
      } catch {
        // fallback to memory
      }
    }
    return this.usersMem.get(email) ?? null;
  }

  private async saveUser(user: AuthUser): Promise<void> {
    this.usersMem.set(user.email, user);
    const db = this.mongo.getDb();
    if (db) {
      try {
        await db.collection('users').replaceOne({ email: user.email }, { ...user }, { upsert: true });
      } catch {
        // non-fatal fallback
      }
    }
  }

  async hasClaimedAdmin(): Promise<boolean> {
    if (this.hasEnvAdmin()) return true;
    for (const u of this.usersMem.values()) {
      if (u.role === 'admin') return true;
    }
    const db = this.mongo.getDb();
    if (db) {
      try {
        const found = await db.collection('users').findOne({ role: 'admin' }, { projection: { email: 1 } });
        if (found) return true;
      } catch {
        // ignore
      }
    }
    return false;
  }

  private async getEnvAdminSessionVersion(): Promise<string> {
    if (this.envAdminSessionVersion) return this.envAdminSessionVersion;
    const db = this.mongo.getDb();
    if (db) {
      try {
        const doc = await db
          .collection('app_settings')
          .findOne({ _id: 'env_admin_session' as unknown as never });
        const sid = (doc as { sid?: string } | null)?.sid;
        if (typeof sid === 'string' && sid.length > 0) {
          this.envAdminSessionVersion = sid;
          return sid;
        }
      } catch {
        // ignore
      }
    }
    return '';
  }

  private async setEnvAdminSessionVersion(sid: string): Promise<void> {
    this.envAdminSessionVersion = sid;
    const db = this.mongo.getDb();
    if (db) {
      try {
        await db
          .collection('app_settings')
          .updateOne(
            { _id: 'env_admin_session' as unknown as never },
            { $set: { sid, updatedAt: Math.floor(Date.now() / 1000) } },
            { upsert: true },
          );
      } catch {
        // ignore
      }
    }
  }

  private async recordPayment(rec: PaymentRecord): Promise<boolean> {
    if (this.paymentsMem.has(rec.paymentId)) return false;
    const db = this.mongo.getDb();
    if (db) {
      try {
        const existing = await db.collection('payments').findOne({ paymentId: rec.paymentId });
        if (existing) return false;
        await db.collection('payments').insertOne({ ...rec });
      } catch {
        // duplicate or transient
      }
    }
    this.paymentsMem.set(rec.paymentId, rec);
    return true;
  }

  async activateSubscription(email: string, paymentId: string, orderId: string, amountInr: number, event: string): Promise<AuthUser> {
    const now = Math.floor(Date.now() / 1000);
    await this.recordPayment({
      paymentId,
      orderId,
      email,
      amountInr,
      currency: 'INR',
      status: 'captured',
      event,
      createdAt: now,
    });

    let user = await this.getUserByEmail(email);
    if (!user) {
      user = {
        email,
        role: 'subscriber',
        subscriptionStatus: 'active',
        subscriptionExpiresAt: now + SUBSCRIPTION_DAYS * 86400,
        sessionVersion: crypto.randomBytes(24).toString('hex'),
        createdAt: now,
        updatedAt: now,
        lastPaymentId: paymentId,
      };
    } else {
      const base = Math.max(now, user.subscriptionExpiresAt || 0);
      user = {
        ...user,
        subscriptionStatus: 'active',
        subscriptionExpiresAt: base + SUBSCRIPTION_DAYS * 86400,
        updatedAt: now,
        lastPaymentId: paymentId,
      };
    }
    await this.saveUser(user);
    return user;
  }

  isSubscriptionActive(user: AuthUser): boolean {
    if (user.role === 'admin') return true;
    const now = Math.floor(Date.now() / 1000);
    return user.subscriptionStatus === 'active' && user.subscriptionExpiresAt > now;
  }

  async resolveSession(req: Request): Promise<AuthUser | null> {
    const cookies = parseCookies(req);
    const rawToken = cookies[SESSION_COOKIE];
    if (!rawToken) return null;

    const payload = verifySignedSession(rawToken);
    if (!payload) return null;

    if (payload.role === 'admin' && this.hasEnvAdmin() && payload.email === Config.ADMIN_EMAIL) {
      const currentSid = await this.getEnvAdminSessionVersion();
      if (!currentSid || !safeTimingEqualStr(payload.sid, currentSid)) {
        return null;
      }
      return {
        email: Config.ADMIN_EMAIL,
        role: 'admin',
        subscriptionStatus: 'active',
        subscriptionExpiresAt: Number.MAX_SAFE_INTEGER,
        sessionVersion: currentSid,
        createdAt: 0,
        updatedAt: 0,
      };
    }

    const user = await this.getUserByEmail(payload.email);
    if (!user) return null;
    if (!user.sessionVersion || !safeTimingEqualStr(payload.sid, user.sessionVersion)) {
      return null;
    }
    return user;
  }

  attachAuth = async (req: AuthenticatedRequest, _res: Response, next: NextFunction) => {
    try {
      req.authUser = (await this.resolveSession(req)) ?? undefined;
    } catch {
      req.authUser = undefined;
    }
    next();
  };

  requireActiveSubscriber = (req: AuthenticatedRequest, res: Response, next: NextFunction) => {
    const user = req.authUser;
    if (!user) {
      if (req.path.startsWith('/api/') || req.path === '/autopsy.csv' || req.path === '/observations' || req.path === '/rejections') {
        res.status(401).json({ error: 'Authentication required' });
        return;
      }
      res.status(401).type('html').send(this.renderAuthPage({ error: 'Please sign in to access AlphaBot.' }));
      return;
    }
    if (!this.isSubscriptionActive(user)) {
      if (req.path.startsWith('/api/') || req.path === '/autopsy.csv' || req.path === '/observations' || req.path === '/rejections') {
        res.status(402).json({ error: 'Active subscription required', subscribe_url: '/subscribe' });
        return;
      }
      res.status(402).type('html').send(this.renderSubscribePage(user));
      return;
    }
    next();
  };

  requireAdmin = (req: AuthenticatedRequest, res: Response, next: NextFunction) => {
    const user = req.authUser;
    if (!user) {
      res.status(401).json({ error: 'Admin authentication required' });
      return;
    }
    if (user.role !== 'admin') {
      res.status(403).type('text/plain').send('Forbidden: Admin access required.');
      return;
    }
    if (req.method === 'POST' && !verifySameOriginPost(req)) {
      res.status(403).type('text/plain').send('Forbidden: Cross-origin POST blocked.');
      return;
    }
    next();
  };

  registerRoutes(app: express.Express): void {
    app.use(this.attachAuth);

    app.get('/login', async (req: AuthenticatedRequest, res: Response) => {
      if (req.authUser) {
        if (this.isSubscriptionActive(req.authUser)) {
          res.redirect(303, '/');
          return;
        }
        res.status(200).type('html').send(this.renderSubscribePage(req.authUser));
        return;
      }
      const claimed = await this.hasClaimedAdmin();
      res.status(200).type('html').send(this.renderAuthPage({ showSetup: !claimed }));
    });

    app.get('/register', async (req: AuthenticatedRequest, res: Response) => {
      if (req.authUser && this.isSubscriptionActive(req.authUser)) {
        res.redirect(303, '/');
        return;
      }
      const claimed = await this.hasClaimedAdmin();
      res.status(200).type('html').send(this.renderAuthPage({ tab: 'register', showSetup: !claimed }));
    });

    app.get('/subscribe', (req: AuthenticatedRequest, res: Response) => {
      if (!req.authUser) {
        res.redirect(303, '/login');
        return;
      }
      if (this.isSubscriptionActive(req.authUser)) {
        res.redirect(303, '/');
        return;
      }
      res.status(200).type('html').send(this.renderSubscribePage(req.authUser));
    });

    app.post('/login', async (req: Request, res: Response) => {
      const ip = this.getClientIp(req);
      const rl = this.checkRateLimit(ip);
      const claimed = await this.hasClaimedAdmin();
      if (rl.blocked) {
        res.status(429).type('html').send(
          this.renderAuthPage({
            error: `Too many failed login attempts. Try again in ${rl.retryMin} minute(s).`,
            showSetup: !claimed,
          }),
        );
        return;
      }

      const email = normalizeEmail(req.body?.email);
      const password = typeof req.body?.password === 'string' ? req.body.password : '';
      if (!email || !password) {
        this.recordFailedLogin(ip);
        res.status(400).type('html').send(
          this.renderAuthPage({ error: 'Valid email and password are required.', showSetup: !claimed }),
        );
        return;
      }

      // Check env-configured admin first
      if (this.hasEnvAdmin() && email === Config.ADMIN_EMAIL) {
        if (!safeTimingEqualStr(password, Config.ADMIN_PASSWORD)) {
          this.recordFailedLogin(ip);
          res.status(401).type('html').send(
            this.renderAuthPage({ error: 'Invalid email or password.', showSetup: !claimed }),
          );
          return;
        }
        this.clearFailedLogin(ip);
        const sid = crypto.randomBytes(24).toString('hex');
        await this.setEnvAdminSessionVersion(sid);
        const token = signSession({
          email,
          role: 'admin',
          sid,
          exp: Math.floor(Date.now() / 1000) + SESSION_TTL_SEC,
        });
        setSessionCookie(req, res, token);
        res.redirect(303, '/');
        return;
      }

      const user = await this.getUserByEmail(email);
      if (!user || !user.passwordHash || !verifyPassword(password, user.passwordHash)) {
        this.recordFailedLogin(ip);
        res.status(401).type('html').send(
          this.renderAuthPage({ error: 'Invalid email or password.', showSetup: !claimed }),
        );
        return;
      }

      this.clearFailedLogin(ip);
      const sid = crypto.randomBytes(24).toString('hex');
      user.sessionVersion = sid;
      user.updatedAt = Math.floor(Date.now() / 1000);
      await this.saveUser(user);

      const token = signSession({
        email: user.email,
        role: user.role,
        sid,
        exp: Math.floor(Date.now() / 1000) + SESSION_TTL_SEC,
      });
      setSessionCookie(req, res, token);
      res.redirect(303, this.isSubscriptionActive(user) ? '/' : '/subscribe');
    });

    app.post('/register', async (req: Request, res: Response) => {
      const claimed = await this.hasClaimedAdmin();
      const email = normalizeEmail(req.body?.email);
      const password = typeof req.body?.password === 'string' ? req.body.password : '';
      if (!email) {
        res.status(400).type('html').send(
          this.renderAuthPage({ tab: 'register', error: 'Please enter a valid email address.', showSetup: !claimed }),
        );
        return;
      }
      if (password.length < 8 || password.length > 128) {
        res.status(400).type('html').send(
          this.renderAuthPage({
            tab: 'register',
            error: 'Password must be between 8 and 128 characters.',
            showSetup: !claimed,
          }),
        );
        return;
      }
      if (this.hasEnvAdmin() && email === Config.ADMIN_EMAIL) {
        res.status(409).type('html').send(
          this.renderAuthPage({ tab: 'register', error: 'Account already exists. Please sign in.', showSetup: !claimed }),
        );
        return;
      }
      const existing = await this.getUserByEmail(email);
      if (existing) {
        res.status(409).type('html').send(
          this.renderAuthPage({ tab: 'register', error: 'Email already registered. Please sign in.', showSetup: !claimed }),
        );
        return;
      }

      const now = Math.floor(Date.now() / 1000);
      const sid = crypto.randomBytes(24).toString('hex');
      const newUser: AuthUser = {
        email,
        role: 'subscriber',
        subscriptionStatus: 'inactive',
        subscriptionExpiresAt: 0,
        sessionVersion: sid,
        passwordHash: hashPassword(password),
        createdAt: now,
        updatedAt: now,
      };
      await this.saveUser(newUser);
      const token = signSession({
        email: newUser.email,
        role: 'subscriber',
        sid,
        exp: now + SESSION_TTL_SEC,
      });
      setSessionCookie(req, res, token);
      res.redirect(303, '/subscribe');
    });

    app.post('/setup-admin', async (req: Request, res: Response) => {
      if (await this.hasClaimedAdmin()) {
        res.status(403).type('text/plain').send('Forbidden: Owner account is already configured.');
        return;
      }
      const email = normalizeEmail(req.body?.email);
      const password = typeof req.body?.password === 'string' ? req.body.password : '';
      if (!email || password.length < 8 || password.length > 128) {
        res.status(400).type('html').send(
          this.renderAuthPage({
            tab: 'setup',
            error: 'Enter a valid owner email and password (8+ chars).',
            showSetup: true,
          }),
        );
        return;
      }

      const now = Math.floor(Date.now() / 1000);
      const sid = crypto.randomBytes(24).toString('hex');
      const adminUser: AuthUser = {
        email,
        role: 'admin',
        subscriptionStatus: 'active',
        subscriptionExpiresAt: Number.MAX_SAFE_INTEGER,
        sessionVersion: sid,
        passwordHash: hashPassword(password),
        createdAt: now,
        updatedAt: now,
      };
      await this.saveUser(adminUser);
      const token = signSession({
        email: adminUser.email,
        role: 'admin',
        sid,
        exp: now + SESSION_TTL_SEC,
      });
      setSessionCookie(req, res, token);
      res.redirect(303, '/');
    });

    app.post('/logout', (req: AuthenticatedRequest, res: Response) => {
      if (req.authUser && !verifySameOriginPost(req)) {
        res.status(403).type('text/plain').send('Forbidden: Cross-origin logout blocked.');
        return;
      }
      clearSessionCookie(req, res);
      res.redirect(303, '/login');
    });

    app.post('/api/billing/create-order', async (req: AuthenticatedRequest, res: Response) => {
      const user = req.authUser;
      if (!user) {
        res.status(401).json({ error: 'Authentication required' });
        return;
      }
      if (!verifySameOriginPost(req)) {
        res.status(403).json({ error: 'Invalid request origin' });
        return;
      }
      if (!Config.RAZORPAY_KEY_ID || !Config.RAZORPAY_KEY_SECRET) {
        res.status(503).json({ error: 'Razorpay billing is not configured on the server yet.' });
        return;
      }

      try {
        const amountPaise = Config.SUBSCRIPTION_PRICE_INR * 100;
        const basicAuth = Buffer.from(`${Config.RAZORPAY_KEY_ID}:${Config.RAZORPAY_KEY_SECRET}`, 'utf8').toString('base64');
        const resp = await fetch('https://api.razorpay.com/v1/orders', {
          method: 'POST',
          headers: {
            Authorization: `Basic ${basicAuth}`,
            'Content-Type': 'application/json',
          },
          body: JSON.stringify({
            amount: amountPaise,
            currency: 'INR',
            receipt: `ab_${Date.now()}`,
            notes: {
              email: user.email,
              plan: 'AlphaBot PRO 30-Day Pass',
            },
          }),
          signal: AbortSignal.timeout(10000),
        });
        if (!resp.ok) {
          res.status(502).json({ error: 'Unable to create Razorpay order right now.' });
          return;
        }
        const order = (await resp.json()) as { id: string; amount: number; currency: string };
        res.json({
          orderId: order.id,
          amount: order.amount,
          currency: order.currency,
          keyId: Config.RAZORPAY_KEY_ID,
          email: user.email,
          priceInr: Config.SUBSCRIPTION_PRICE_INR,
        });
      } catch {
        res.status(502).json({ error: 'Razorpay order creation failed.' });
      }
    });

    app.post('/api/billing/verify', async (req: AuthenticatedRequest, res: Response) => {
      const user = req.authUser;
      if (!user) {
        res.status(401).json({ error: 'Authentication required' });
        return;
      }
      if (!verifySameOriginPost(req)) {
        res.status(403).json({ error: 'Invalid request origin' });
        return;
      }
      if (!Config.RAZORPAY_KEY_SECRET) {
        res.status(503).json({ error: 'Razorpay secret not configured' });
        return;
      }

      const orderId = typeof req.body?.razorpay_order_id === 'string' ? req.body.razorpay_order_id.trim() : '';
      const paymentId = typeof req.body?.razorpay_payment_id === 'string' ? req.body.razorpay_payment_id.trim() : '';
      const signature = typeof req.body?.razorpay_signature === 'string' ? req.body.razorpay_signature.trim() : '';
      if (!orderId || !paymentId || !signature) {
        res.status(400).json({ error: 'Missing Razorpay verification fields' });
        return;
      }

      const expected = crypto
        .createHmac('sha256', Config.RAZORPAY_KEY_SECRET)
        .update(`${orderId}|${paymentId}`)
        .digest('hex');

      if (!safeTimingEqualStr(signature, expected)) {
        res.status(400).json({ error: 'Invalid payment signature' });
        return;
      }

      const updated = await this.activateSubscription(
        user.email,
        paymentId,
        orderId,
        Config.SUBSCRIPTION_PRICE_INR,
        'checkout.verified',
      );
      res.json({
        ok: true,
        subscriptionStatus: updated.subscriptionStatus,
        subscriptionExpiresAt: updated.subscriptionExpiresAt,
      });
    });

    app.post('/api/billing/webhook', express.raw({ type: 'application/json' }), async (req: Request, res: Response) => {
      if (!Config.RAZORPAY_WEBHOOK_SECRET) {
        res.status(503).json({ error: 'Webhook secret not configured' });
        return;
      }
      const sig = String(req.headers['x-razorpay-signature'] ?? '').trim();
      const rawBody = Buffer.isBuffer(req.body) ? req.body : Buffer.from(JSON.stringify(req.body ?? {}), 'utf8');
      if (!sig || rawBody.length === 0) {
        res.status(400).json({ error: 'Missing webhook signature or payload' });
        return;
      }

      const expected = crypto
        .createHmac('sha256', Config.RAZORPAY_WEBHOOK_SECRET)
        .update(rawBody)
        .digest('hex');

      if (!safeTimingEqualStr(sig, expected)) {
        res.status(400).json({ error: 'Invalid webhook signature' });
        return;
      }

      try {
        const evt = JSON.parse(rawBody.toString('utf8')) as {
          event?: string;
          payload?: {
            payment?: {
              entity?: {
                id?: string;
                order_id?: string;
                amount?: number;
                email?: string;
                notes?: { email?: string };
              };
            };
          };
        };
        const eventName = String(evt.event ?? '');
        if (eventName === 'payment.captured' || eventName === 'order.paid' || eventName === 'subscription.charged') {
          const p = evt.payload?.payment?.entity;
          const paymentId = typeof p?.id === 'string' ? p.id.trim() : '';
          const orderId = typeof p?.order_id === 'string' ? p.order_id.trim() : '';
          const email = normalizeEmail(p?.notes?.email ?? p?.email);
          const amountInr = typeof p?.amount === 'number' ? Math.round(p.amount / 100) : Config.SUBSCRIPTION_PRICE_INR;
          if (paymentId && email) {
            await this.activateSubscription(email, paymentId, orderId, amountInr, eventName);
          }
        }
        res.status(200).json({ received: true });
      } catch {
        res.status(400).json({ error: 'Malformed webhook JSON' });
      }
    });
  }

  renderAuthPage(opts: { tab?: 'login' | 'register' | 'setup'; error?: string; showSetup?: boolean } = {}): string {
    const tab = opts.tab ?? 'login';
    const showSetup = Boolean(opts.showSetup) && !this.hasEnvAdmin();
    const errorHtml = opts.error
      ? `<div class="auth-alert">${esc(opts.error)}</div>`
      : '';
    const setupTabBtn = showSetup
      ? `<button type="button" class="tab-btn ${tab === 'setup' ? 'active' : ''}" data-tab="setup">Owner Setup</button>`
      : '';
    const setupPane = showSetup
      ? `<form method="post" action="/setup-admin" class="auth-form ${tab === 'setup' ? 'active' : ''}" data-pane="setup">
          <div class="setup-note">First-run setup: claim the Owner Admin account before configuring environment secrets.</div>
          <label class="fld-lbl">Owner Email
            <input type="email" name="email" required autocomplete="email" placeholder="owner@alphabot.pro" class="fld-in">
          </label>
          <label class="fld-lbl">Owner Password (8+ chars)
            <input type="password" name="password" required minlength="8" autocomplete="new-password" placeholder="••••••••" class="fld-in">
          </label>
          <button type="submit" class="cta-btn">Claim Owner Access →</button>
        </form>`
      : '';

    return `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>AlphaBot v11.0 PRO · Sign In &amp; Subscribe</title>
<meta name="description" content="Sign in or subscribe to AlphaBot v11.0 PRO AI Command Deck.">
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&family=JetBrains+Mono:wght@500;700&display=swap" rel="stylesheet">
<style>
:root {
  --bg:#060a14; --card:rgba(15,23,42,.78); --border:rgba(148,163,184,.16);
  --accent:#00d4ff; --accent2:#7c3aed; --success:#00e676; --danger:#ff3b5c;
  --text:#e8eef5; --muted:#94a3b8;
}
* { box-sizing:border-box; }
body {
  margin:0; min-height:100vh; display:flex; align-items:center; justify-content:center; padding:20px;
  font-family:'Inter',system-ui,sans-serif; color:var(--text);
  background:
    radial-gradient(circle at 15% 20%, rgba(0,212,255,.15), transparent 40%),
    radial-gradient(circle at 85% 80%, rgba(124,58,237,.18), transparent 42%),
    linear-gradient(160deg, #09101f 0%, #050710 100%);
}
.shell {
  width:100%; max-width:940px; display:grid; grid-template-columns:1.05fr .95fr; gap:24px; align-items:stretch;
}
.glass {
  background:var(--card); backdrop-filter:blur(18px); -webkit-backdrop-filter:blur(18px);
  border:1px solid var(--border); border-radius:20px; padding:28px;
  box-shadow:0 24px 60px rgba(0,0,0,.55), inset 0 1px 0 rgba(255,255,255,.05);
}
.brand { display:flex; align-items:center; gap:12px; margin-bottom:18px; }
.orb {
  width:46px; height:46px; border-radius:14px; display:flex; align-items:center; justify-content:center;
  font-size:22px; background:linear-gradient(135deg, rgba(0,212,255,.22), rgba(124,58,237,.22));
  border:1px solid rgba(0,212,255,.45); box-shadow:0 0 24px rgba(0,212,255,.2);
}
.b-title { font-size:22px; font-weight:800; letter-spacing:-.02em; }
.ver {
  font-size:11px; padding:2px 8px; border-radius:999px; margin-left:6px;
  background:linear-gradient(135deg,var(--accent),var(--accent2)); color:#040812; font-weight:800;
}
.hero-h { font-size:26px; font-weight:800; line-height:1.2; margin:0 0 12px; letter-spacing:-.02em; }
.hero-p { font-size:14px; color:var(--muted); line-height:1.6; margin:0 0 20px; }
.feat-list { list-style:none; padding:0; margin:0 0 22px; display:flex; flex-direction:column; gap:10px; }
.feat-list li {
  display:flex; align-items:center; gap:10px; font-size:13.5px; color:#cbd5e1;
  background:rgba(255,255,255,.03); border:1px solid rgba(255,255,255,.06);
  padding:10px 12px; border-radius:12px;
}
.price-box {
  display:flex; align-items:baseline; justify-content:space-between;
  padding:16px 18px; border-radius:14px;
  background:linear-gradient(135deg, rgba(0,212,255,.10), rgba(124,58,237,.12));
  border:1px solid rgba(0,212,255,.32);
}
.price-val { font-family:'JetBrains Mono',monospace; font-size:28px; font-weight:800; color:var(--accent); }
.price-sub { font-size:12px; color:var(--muted); }
.tabs { display:flex; gap:8px; margin-bottom:18px; background:rgba(2,6,23,.55); padding:5px; border-radius:12px; border:1px solid var(--border); }
.tab-btn {
  flex:1; border:0; background:transparent; color:var(--muted); padding:9px 10px; border-radius:9px;
  font-weight:700; font-size:12.5px; cursor:pointer; transition:all .15s;
}
.tab-btn.active { background:linear-gradient(135deg, rgba(0,212,255,.22), rgba(124,58,237,.22)); color:var(--text); border:1px solid rgba(0,212,255,.35); }
.auth-form { display:none; flex-direction:column; gap:14px; }
.auth-form.active { display:flex; }
.fld-lbl { display:flex; flex-direction:column; gap:6px; font-size:12px; font-weight:600; color:#cbd5e1; }
.fld-in {
  width:100%; padding:11px 13px; border-radius:10px; border:1px solid var(--border);
  background:rgba(2,6,23,.75); color:var(--text); font-size:14px; outline:none;
}
.fld-in:focus { border-color:var(--accent); box-shadow:0 0 0 3px rgba(0,212,255,.16); }
.cta-btn {
  margin-top:4px; border:0; padding:12px 16px; border-radius:11px; cursor:pointer; font-weight:800; font-size:14px;
  background:linear-gradient(135deg,#00d4ff,#7c3aed); color:#040812; transition:transform .15s, box-shadow .15s;
}
.cta-btn:hover { transform:translateY(-1px); box-shadow:0 10px 26px rgba(0,212,255,.3); }
.auth-alert {
  margin-bottom:14px; padding:10px 12px; border-radius:10px; font-size:12.5px; font-weight:600;
  background:rgba(255,59,92,.14); border:1px solid rgba(255,59,92,.38); color:#ff8fa3;
}
.setup-note {
  padding:10px 12px; border-radius:10px; font-size:12px; line-height:1.45;
  background:rgba(0,212,255,.10); border:1px solid rgba(0,212,255,.28); color:#bae6fd;
}
.foot-note { margin-top:16px; font-size:11.5px; color:var(--muted); text-align:center; }
@media (max-width: 820px) { .shell { grid-template-columns:1fr; } }
</style>
</head>
<body>
<div class="shell">
  <section class="glass">
    <div class="brand">
      <div class="orb">🤖</div>
      <div>
        <div class="b-title">AlphaBot<span class="ver">v11.0 PRO</span></div>
        <div style="font-size:12px;color:var(--muted)">Institutional Crypto Signal &amp; Risk Command Deck</div>
      </div>
    </div>
    <h1 class="hero-h">Real-Time Impulse Radar &amp; 3-Tier Scale-Out Signals</h1>
    <p class="hero-p">Access live SmartSL trade plans, 1-second Binance orderbook/CVD telemetry, and the persisted 15-Signal Feed in read-only Pro mode.</p>
    <ul class="feat-list">
      <li>⚡ 5m Fast-Track + 15m Impulse &amp; SmartSL Engine</li>
      <li>🎯 Live TP1 (50%) / TP2 (30%) / TP3 (20%) Tracking</li>
      <li>🔔 Instant Browser Toast, Audio Chime &amp; Trade Autopsy</li>
      <li>🔒 Single-Session Security &amp; Instant Razorpay Activation</li>
    </ul>
    <div class="price-box">
      <div>
        <div style="font-size:12px;font-weight:700;text-transform:uppercase;letter-spacing:.06em;color:#cbd5e1">Pro Monthly Pass</div>
        <div class="price-sub">30 Days · Read-Only Command Deck</div>
      </div>
      <div class="price-val">₹${Config.SUBSCRIPTION_PRICE_INR}<span style="font-size:13px;color:var(--muted)">/30d</span></div>
    </div>
  </section>

  <section class="glass">
    <div class="tabs">
      <button type="button" class="tab-btn ${tab === 'login' ? 'active' : ''}" data-tab="login">Sign In</button>
      <button type="button" class="tab-btn ${tab === 'register' ? 'active' : ''}" data-tab="register">Create Account</button>
      ${setupTabBtn}
    </div>
    ${errorHtml}
    <form method="post" action="/login" class="auth-form ${tab === 'login' ? 'active' : ''}" data-pane="login">
      <label class="fld-lbl">Email Address
        <input type="email" name="email" required autocomplete="email" placeholder="you@example.com" class="fld-in">
      </label>
      <label class="fld-lbl">Password
        <input type="password" name="password" required autocomplete="current-password" placeholder="••••••••" class="fld-in">
      </label>
      <button type="submit" class="cta-btn">Sign In to Command Deck →</button>
    </form>

    <form method="post" action="/register" class="auth-form ${tab === 'register' ? 'active' : ''}" data-pane="register">
      <label class="fld-lbl">Email Address
        <input type="email" name="email" required autocomplete="email" placeholder="you@example.com" class="fld-in">
      </label>
      <label class="fld-lbl">Password (min 8 chars)
        <input type="password" name="password" required minlength="8" autocomplete="new-password" placeholder="Create strong password" class="fld-in">
      </label>
      <button type="submit" class="cta-btn">Create Account &amp; Subscribe →</button>
    </form>

    ${setupPane}
    <div class="foot-note">Protected by single-session lock &amp; encrypted HttpOnly cookies.</div>
  </section>
</div>
<script>
(function(){
  var btns = document.querySelectorAll('.tab-btn');
  var panes = document.querySelectorAll('.auth-form');
  btns.forEach(function(btn){
    btn.addEventListener('click', function(){
      var t = btn.getAttribute('data-tab');
      btns.forEach(function(b){ b.classList.toggle('active', b === btn); });
      panes.forEach(function(p){ p.classList.toggle('active', p.getAttribute('data-pane') === t); });
    });
  });
})();
</script>
</body>
</html>`;
  }

  renderSubscribePage(user: AuthUser): string {
    const razorpayConfigured = Boolean(Config.RAZORPAY_KEY_ID && Config.RAZORPAY_KEY_SECRET);
    return `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Activate Pro Subscription · AlphaBot v11.0 PRO</title>
<script src="https://checkout.razorpay.com/v1/checkout.js"></script>
<style>
body {
  margin:0; min-height:100vh; display:flex; align-items:center; justify-content:center; padding:20px;
  font-family:'Inter',system-ui,sans-serif; color:#e8eef5;
  background:
    radial-gradient(circle at 20% 20%, rgba(0,212,255,.16), transparent 42%),
    radial-gradient(circle at 80% 80%, rgba(124,58,237,.18), transparent 42%),
    linear-gradient(160deg, #09101f 0%, #050710 100%);
}
.card {
  width:100%; max-width:480px; padding:28px; border-radius:20px;
  background:rgba(15,23,42,.82); backdrop-filter:blur(18px);
  border:1px solid rgba(148,163,184,.18); box-shadow:0 24px 60px rgba(0,0,0,.55);
}
.badge { display:inline-block; padding:4px 10px; border-radius:999px; font-size:11px; font-weight:700; background:rgba(0,212,255,.14); color:#00d4ff; border:1px solid rgba(0,212,255,.3); margin-bottom:12px; }
h1 { margin:0 0 8px; font-size:22px; }
p { margin:0 0 18px; color:#94a3b8; font-size:13.5px; line-height:1.5; }
.plan {
  padding:16px; border-radius:14px; margin-bottom:18px;
  background:rgba(0,212,255,.08); border:1px solid rgba(0,212,255,.28);
  display:flex; justify-content:space-between; align-items:center;
}
.amt { font-size:28px; font-weight:800; color:#00e676; font-family:monospace; }
.btn {
  width:100%; border:0; padding:13px 16px; border-radius:11px; cursor:pointer; font-weight:800; font-size:14px;
  background:linear-gradient(135deg,#00d4ff,#7c3aed); color:#040812;
}
.btn:disabled { opacity:.55; cursor:not-allowed; }
.btn-out {
  margin-top:10px; width:100%; border:1px solid rgba(148,163,184,.25); padding:10px; border-radius:10px;
  background:transparent; color:#94a3b8; cursor:pointer; font-weight:600;
}
#bill-status { margin-top:12px; font-size:12.5px; min-height:18px; color:#bae6fd; }
</style>
</head>
<body>
<div class="card">
  <span class="badge">👤 ${esc(user.email)}</span>
  <h1>Activate AlphaBot PRO</h1>
  <p>Your account is ready. Unlock 30 days of live institutional crypto signals, SmartSL levels, and the real-time 15-Signal Feed.</p>
  <div class="plan">
    <div>
      <div style="font-weight:700">30-Day Pro Access</div>
      <div style="font-size:12px;color:#94a3b8">Read-Only Dashboard + Live Alerts</div>
    </div>
    <div class="amt">₹${Config.SUBSCRIPTION_PRICE_INR}</div>
  </div>
  ${
    razorpayConfigured
      ? `<button type="button" id="pay-btn" class="btn">Pay ₹${Config.SUBSCRIPTION_PRICE_INR} with Razorpay →</button>`
      : `<div style="padding:12px;border-radius:10px;background:rgba(255,184,0,.12);border:1px solid rgba(255,184,0,.3);color:#ffd166;font-size:12.5px">Razorpay keys are not configured yet on this server. Contact the admin or configure RAZORPAY_KEY_ID &amp; RAZORPAY_KEY_SECRET.</div>`
  }
  <div id="bill-status"></div>
  <form method="post" action="/logout"><button type="submit" class="btn-out">Sign Out</button></form>
</div>
<script>
(function(){
  var btn = document.getElementById('pay-btn');
  var statusEl = document.getElementById('bill-status');
  if (!btn) return;
  btn.addEventListener('click', function(){
    btn.disabled = true;
    statusEl.textContent = 'Creating secure Razorpay order...';
    fetch('/api/billing/create-order', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-Requested-With': 'XMLHttpRequest' },
      body: '{}'
    })
    .then(function(r){ return r.json().then(function(d){ return { ok: r.ok, d: d }; }); })
    .then(function(res){
      if (!res.ok) throw new Error(res.d.error || 'Order failed');
      if (typeof window.Razorpay === 'undefined') throw new Error('Razorpay Checkout failed to load');
      var rzp = new window.Razorpay({
        key: res.d.keyId,
        amount: res.d.amount,
        currency: res.d.currency,
        name: 'AlphaBot v11.0 PRO',
        description: '30-Day Pro Command Deck Access',
        order_id: res.d.orderId,
        prefill: { email: res.d.email },
        theme: { color: '#00d4ff' },
        handler: function(response){
          statusEl.textContent = 'Verifying payment signature...';
          fetch('/api/billing/verify', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json', 'X-Requested-With': 'XMLHttpRequest' },
            body: JSON.stringify(response)
          })
          .then(function(vr){ return vr.json().then(function(vd){ return { ok: vr.ok, d: vd }; }); })
          .then(function(vres){
            if (!vres.ok) throw new Error(vres.d.error || 'Verification failed');
            statusEl.textContent = 'Subscription activated! Loading dashboard...';
            window.location.href = '/';
          })
          .catch(function(err){
            statusEl.textContent = err.message || 'Verification failed';
            btn.disabled = false;
          });
        },
        modal: {
          ondismiss: function(){
            statusEl.textContent = 'Checkout cancelled.';
            btn.disabled = false;
          }
        }
      });
      rzp.open();
    })
    .catch(function(err){
      statusEl.textContent = err.message || 'Unable to start checkout';
      btn.disabled = false;
    });
  });
})();
</script>
</body>
</html>`;
  }
}
