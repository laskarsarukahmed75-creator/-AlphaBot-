import { Db, MongoClient } from 'mongodb';
import { AutopsyRecord } from './autopsy.js';
import { Config } from './config.js';
import { ActiveTrade, MemoryState, ObservationRecord, RejectedRecord, SignalFeedItem } from './types.js';

export class MongoPersistence {
  private client: MongoClient | null = null;
  private db: Db | null = null;

  get connected(): boolean {
    return this.db !== null;
  }

  getDb(): Db | null {
    return this.db;
  }

  async connect(): Promise<boolean> {
    if (!Config.MONGO_URI) {
      return false;
    }
    try {
      this.client = new MongoClient(Config.MONGO_URI, {
        serverSelectionTimeoutMS: 4000,
        connectTimeoutMS: 4000,
      });
      await this.client.connect();
      await this.client.db('admin').command({ ping: 1 });
      this.db = this.client.db(Config.MONGO_DB_NAME);
      await Promise.all([
        this.db.collection('trades').createIndex({ id: 1 }, { unique: true }),
        this.db.collection('trades').createIndex({ status: 1 }),
        this.db.collection('observations').createIndex({ timestamp: -1 }),
        this.db.collection('rejected_signals').createIndex({ timestamp: -1 }),
        this.db.collection('trade_autopsy').createIndex({ trade_id: 1 }, { unique: true }),
        this.db.collection('signal_feed').createIndex({ signal_id: 1 }, { unique: true }),
        this.db.collection('signal_feed').createIndex({ fired_at: -1 }),
        this.db.collection('users').createIndex({ email: 1 }, { unique: true }),
        this.db.collection('payments').createIndex({ paymentId: 1 }, { unique: true }),
      ]);
      console.log('✅ MongoDB connected & indexes ready');
      return true;
    } catch (err) {
      console.warn('⚠️ MongoDB unavailable — running in-memory:', err instanceof Error ? err.message : String(err));
      this.client = null;
      this.db = null;
      return false;
    }
  }

  async loadState(): Promise<{
    memory: Partial<MemoryState> | null;
    openTrades: ActiveTrade[];
    observations: ObservationRecord[];
    rejections: RejectedRecord[];
    autopsyRecords: AutopsyRecord[];
    signalFeed: SignalFeedItem[];
  }> {
    if (!this.db) {
      return {
        memory: null,
        openTrades: [],
        observations: [],
        rejections: [],
        autopsyRecords: [],
        signalFeed: [],
      };
    }
    try {
      const [memDoc, openDocs, obsDocs, rejDocs, autDocs, feedDocs] = await Promise.all([
        this.db.collection('global_bot_memory').findOne({ _id: 'global_state' as unknown as never }),
        this.db.collection('trades').find({ status: 'open' }, { projection: { _id: 0 } }).toArray(),
        this.db.collection('observations').find({}, { projection: { _id: 0 } }).sort({ timestamp: -1 }).limit(200).toArray(),
        this.db.collection('rejected_signals').find({}, { projection: { _id: 0 } }).sort({ timestamp: -1 }).limit(500).toArray(),
        this.db.collection('trade_autopsy').find({}, { projection: { _id: 0 } }).sort({ entry_time: -1 }).limit(500).toArray(),
        this.db.collection('signal_feed').find({}, { projection: { _id: 0 } }).sort({ fired_at: -1 }).limit(15).toArray(),
      ]);
      return {
        memory: (memDoc as unknown as Partial<MemoryState>) ?? null,
        openTrades: openDocs as unknown as ActiveTrade[],
        observations: obsDocs as unknown as ObservationRecord[],
        rejections: rejDocs as unknown as RejectedRecord[],
        autopsyRecords: autDocs as unknown as AutopsyRecord[],
        signalFeed: feedDocs as unknown as SignalFeedItem[],
      };
    } catch {
      return {
        memory: null,
        openTrades: [],
        observations: [],
        rejections: [],
        autopsyRecords: [],
        signalFeed: [],
      };
    }
  }

  async saveMemory(mem: MemoryState): Promise<void> {
    if (!this.db) return;
    try {
      await this.db.collection('global_bot_memory').updateOne(
        { _id: 'global_state' as unknown as never },
        { $set: { ...mem } },
        { upsert: true },
      );
    } catch {
      // non-fatal
    }
  }

  async saveTrade(trade: ActiveTrade): Promise<void> {
    if (!this.db) return;
    try {
      await this.db.collection('trades').replaceOne(
        { id: trade.id },
        { ...trade, status: trade.status ?? 'open' },
        { upsert: true },
      );
    } catch {
      // non-fatal
    }
  }

  async saveObservation(obs: ObservationRecord): Promise<void> {
    if (!this.db) return;
    try {
      await this.db.collection('observations').insertOne({ ...obs });
    } catch {
      // non-fatal
    }
  }

  async saveRejection(rej: RejectedRecord): Promise<void> {
    if (!this.db) return;
    try {
      await this.db.collection('rejected_signals').insertOne({ ...rej });
    } catch {
      // non-fatal
    }
  }

  async saveAutopsy(record: AutopsyRecord): Promise<void> {
    if (!this.db) return;
    try {
      await this.db.collection('trade_autopsy').replaceOne(
        { trade_id: record.trade_id },
        { ...record },
        { upsert: true },
      );
    } catch {
      // non-fatal
    }
  }

  async saveSignalFeedItem(item: SignalFeedItem): Promise<void> {
    if (!this.db) return;
    try {
      await this.db.collection('signal_feed').replaceOne(
        { signal_id: item.signal_id },
        { ...item },
        { upsert: true },
      );
    } catch {
      // non-fatal
    }
  }
}
