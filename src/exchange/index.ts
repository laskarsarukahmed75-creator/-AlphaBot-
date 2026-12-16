import { Config } from '../config.js';
import { BybitExchangeProvider, DeltaExchangeProvider, OkxExchangeProvider } from './adapters.js';
import { BinanceExchangeProvider } from './binance.js';
import { ExchangeProvider } from './provider.js';

export function createExchangeProvider(): ExchangeProvider {
  const auth = {
    apiKey: Config.EXCHANGE_API_KEY,
    apiSecret: Config.EXCHANGE_API_SECRET,
    realtimeWsEnabled: Config.REALTIME_WS_ENABLED,
  };

  switch (Config.EXCHANGE_PROVIDER) {
    case 'bybit':
      return new BybitExchangeProvider(auth);
    case 'okx':
      return new OkxExchangeProvider(auth);
    case 'delta':
      return new DeltaExchangeProvider(auth);
    case 'binance':
    default:
      return new BinanceExchangeProvider(auth);
  }
}

export type { ExchangeProvider, StreamStatus, RealtimeTickEvent } from './provider.js';
export { quantizeToStep, getFallbackPrecision } from './provider.js';
