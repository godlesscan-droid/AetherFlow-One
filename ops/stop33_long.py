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


LONG_SETUP_VERSION = 'rsi-recovery-btc24h-v2'


def rsi14(closes):
    changes = [b - a for a, b in zip(closes, closes[1:])]
    gain = sum(max(value, 0) for value in changes[:14]) / 14
    loss = sum(max(-value, 0) for value in changes[:14]) / 14
    for value in changes[14:]:
        gain = (13 * gain + max(value, 0)) / 14
        loss = (13 * loss + max(-value, 0)) / 14
    return 100 * gain / (gain + loss) if gain + loss else 50.0


def long_setup(history, btc_return_24h):
    """Classify 100 consecutive, completed 15-minute candles in time order."""
    if len(history) != 100:
        raise ValueError('LONG_HISTORY_LENGTH')
    closes = [bar['c'] for bar in history]
    previous, current = history[-2:]
    previous_rsi, momentum = rsi14(closes[:-1]), rsi14(closes)
    average_volume = sum(bar['v'] for bar in history[-13:-1]) / 12
    relative_volume = current['v'] / average_volume if average_volume > 0 else 0.0
    width = current['h'] - current['l']
    close_strength = (current['c'] - current['l']) / width if width > 0 else 0.0
    checks = {
        'LONG_BTC_REGIME': btc_return_24h > 0,
        'LONG_RSI_RECOVERY': previous_rsi < 40 <= momentum <= 58,
        'LONG_PRICE_RECOVERY': current['c'] > max(current['o'], previous['h']),
        'LONG_CLOSE_STRENGTH': close_strength >= .65,
        'LONG_RELATIVE_VOLUME': relative_volume >= .85,
    }
    values = {
        'RSI14': momentum, 'Previous RSI14': previous_rsi, 'BTC Return 24h': btc_return_24h,
        'Relative Volume 15m': relative_volume, 'Close Strength': close_strength,
        'Previous High': previous['h'], 'Signal Close': current['c'],
    }
    return values, [name for name, passed in checks.items() if not passed]
