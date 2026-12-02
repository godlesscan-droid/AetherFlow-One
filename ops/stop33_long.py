"""Entry conditions for a STOP33 paper long."""

STABLE_BASES = frozenset("""
BUSD DAI DOLA EURI EURC EURT FDUSD FRAX GUSD LUSD PYUSD RLUSD SUSD
TUSD USDB USDC USDD USDE USDG USD1 USD0 USDP USDS USDT USDX USYC XUSD
""".split())


def is_stable_symbol(symbol):
    if '-' in symbol:
        return symbol.split('-', 1)[0] in STABLE_BASES
    for quote in ('USDT', 'USDC', 'USD'):
        product = symbol.split('_', 1)[0]
        if product.endswith(quote) and product[:-len(quote)] in STABLE_BASES:
            return True
    return False


def ema(values, period):
    result = [sum(values[:period]) / period]
    step = 2 / (period + 1)
    for value in values[period:]:
        result.append(result[-1] + step * (value - result[-1]))
    return result


def rsi14(closes):
    changes = [b - a for a, b in zip(closes, closes[1:])]
    gain = sum(max(value, 0) for value in changes[:14]) / 14
    loss = sum(max(-value, 0) for value in changes[:14]) / 14
    for value in changes[14:]:
        gain = (13 * gain + max(value, 0)) / 14
        loss = (13 * loss + max(-value, 0)) / 14
    return 100 * gain / (gain + loss) if gain + loss else 50.0


def long_setup(history):
    """Classify 100 consecutive, completed 15-minute candles in time order."""
    if len(history) != 100:
        raise ValueError('LONG_HISTORY_LENGTH')
    closes = [bar['c'] for bar in history]
    fast = ema(closes, 20)
    slow = ema(closes, 50)
    previous, current = history[-2:]
    momentum = rsi14(closes)
    average_volume = sum(bar['v'] for bar in history[-13:-1]) / 12
    relative_volume = current['v'] / average_volume if average_volume > 0 else 0.0
    checks = {
        'LONG_EMA_TREND': fast[-1] > slow[-1],
        'LONG_PULLBACK': previous['l'] <= fast[-2],
        'LONG_RECOVERY': current['c'] > max(fast[-1], previous['h'], current['o']),
        'LONG_RSI': 52 <= momentum <= 68,
        'LONG_RELATIVE_VOLUME': relative_volume >= 1.15,
    }
    values = {
        'EMA20': fast[-1], 'EMA50': slow[-1], 'RSI14': momentum,
        'Relative Volume 15m': relative_volume, 'Previous Low': previous['l'],
        'Previous High': previous['h'], 'Previous EMA20': fast[-2], 'Signal Close': current['c'],
    }
    return values, [name for name, passed in checks.items() if not passed]
