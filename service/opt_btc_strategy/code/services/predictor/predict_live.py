"""
predict_live_slim.py

Копия predict_live.py, но вычисляет только 40 фичей из model.pkl.
Интерфейс идентичен: predict(), predict_from_db(), predict_live().
"""

import copy
import json
import logging
import math
import os
import pickle
import time
import warnings
import numpy as np
import pandas as pd
import psycopg2
from numpy.lib.stride_tricks import sliding_window_view as _sliding_window_view
from sqlalchemy import create_engine, text
from dotenv import load_dotenv

warnings.filterwarnings("ignore", message=".*InconsistentVersionWarning.*")
warnings.filterwarnings("ignore")

# ── Logging setup (H6) ───────────────────────────────────────────────────────
_LOG_LEVEL = os.getenv('PREDICT_LIVE_LOG_LEVEL', 'INFO').upper()
logging.basicConfig(
    format='%(asctime)s.%(msecs)03d [%(levelname)s] %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S',
    level=getattr(logging, _LOG_LEVEL, logging.INFO),
)
log = logging.getLogger('predict_live')

load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', '.env'))

_last_ob_ts_ms: int | None = None

_BTC_WARMUP    = 10920
_BTC_KEEP_ROWS = _BTC_WARMUP + 600          # сколько raw-строк держать в памяти
_btc_cache: dict = {'last_ts_ms': None, 'first_ts_ms': None, 'computed': None}
_ob_dynamics_cache: dict = {}

# ---------------------------------------------------------------------------
# Инкрементальный кэш данных для цикла predict_live
# ---------------------------------------------------------------------------
# Ордербуки: полный фетч при смене маркета, иначе только новые строки
_live_market_slug:       str | None        = None
_live_market_start_ms:   int | None        = None
_live_poly_df:           pd.DataFrame | None = None   # все снапшоты текущего маркета
_live_ob_last_ts:        int | None        = None     # ts_ms последней загруженной строки

# BTC: накопительный кэш raw-строк из binance_kline, не более _BTC_KEEP_ROWS
_live_btc_raw:            pd.DataFrame | None = None   # raw формат (open_price/high_price/…)
_live_btc_last_open_time: int | None          = None

# OB производные колонки: кэш растёт инкрементально, только для новых строк
_live_poly_derived:        pd.DataFrame | None = None

# Per-market скалярное состояние (сбрасывается при смене маркета)
_live_ob_first_mid_down:   float = float('nan')
_live_ob_open_imb_down:    float = float('nan')

_live_imb_pos_up:          int   = 0
_live_imb_total_up:        int   = 0
_live_btc_trend300_at_start: float = float('nan')
_live_btc_rsi14_at_start:    float = float('nan')
_live_btc_rvol60_at_start:   float = float('nan')
_live_btc_close_at_start:    float = float('nan')
_live_ob_open_imb_up:        float = float('nan')
_live_ob_open_total_depth_up: float = float('nan')

MODEL_PATH = os.getenv(
    'MODEL_PATH',
    os.path.join(os.path.dirname(os.path.abspath(__file__)), 'model_25apr_8may.pkl'),
)
CRASH_SLOTS_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "crash_slots.json")

# ---------------------------------------------------------------------------
# Feature list (40 фичей из model.pkl)
# ---------------------------------------------------------------------------

MODEL_FEATURES = [
    'dist_btc_market_open', 'micro_price_up', 'micro_price_down', 'up_ask_dist_50',
    'btc_trend300_at_start', 'open_imbalance_up', 'cum_delta_1800', 'open_total_depth_up',
    'btc_rsi14_at_start', 'asks_7_price_up', 'parkinson_vol_900', 'ret_10800',
    'asks_7_price_down', 'btc_rvol60_at_start', 'zscore_1800', 'ret_3600',
    'vw_ret_900', 'skew_900', 'asks_9_price_up', 'imb_pos_frac_up',
    'ret_1800', 'net_taker_flow_900', 'kurt_900', 'asks_2_price_down',
    'asks_3_price_up', 'mid_slope_up', 'vol_of_vol_300', 'asks_8_price_down',
    'norm_delta_900', 'skew_300',
]

_crash_set: set = set()
try:
    with open(CRASH_SLOTS_PATH) as _f:
        _crash_set = {(s['day_of_week'], s['hour_utc']) for s in json.load(_f)}
    log.info("[INIT] crash slots loaded: %d", len(_crash_set))
except Exception:
    pass

_model = None
_model_features = MODEL_FEATURES
_calibrator = None
try:
    with open(MODEL_PATH, 'rb') as _f:
        _export = pickle.load(_f)
    if isinstance(_export, dict):
        _model          = _export['model']
        _model_features = _export.get('features', MODEL_FEATURES)
        _calibrator     = _export.get('calibrator', None)
    else:
        _model = _export
    cal_name = type(_calibrator).__name__ if _calibrator is not None else 'none'
    log.info("[INIT] model loaded (%s, %d features, calibrator=%s)",
             type(_model).__name__, len(_model_features), cal_name)
except Exception as e:
    log.error("[INIT] model NOT loaded: %s", e)

# ── Capital allocation ───────────────────────────────────────────────────────
MAX_MARKET_FRACTION = 0.07
KELLY_MULTIPLIER    = 0.5
FEE_FACTOR          = 0.25

# ── Entry filter ─────────────────────────────────────────────────────────────
MIN_EDGE          = 0.05
LEVEL2_MIN_EDGE   = 0.015
ENTRY_MIN_ELAPSED = 13.5
ENTRY_MAX_ELAPSED = 14.5
PRICE_MIN         = 0.5
PRICE_MAX         = 1.0

# ── Must-have фичи (H1) ──────────────────────────────────────────────────────
# Фичи, NaN в которых однозначно блокирует тик (даже если их < 4).
# Эти фичи являются "точкой отказа" модели — без них любое предсказание
# бессмысленно. Перечислены те, что:
#   1) Описывают текущее состояние цены/рынка (без них нет контекста).
#   2) В training-данных НИКОГДА не были NaN.
MUST_HAVE_FEATURES = {
    'dist_btc_market_open',   # drift BTC от старта маркета
    'micro_price_up',         # текущий уровень up-маркета
    'micro_price_down',       # текущий уровень down-маркета
    'mid_slope_up',           # тренд внутри маркета
}

# ── Минимальная ставка ──────────────────────────────────────────────────────
MIN_BET_USD = float(os.getenv('MIN_BET_USD', '1.0'))

# ── Advisory lock id для single-instance защиты (C5) ────────────────────────
PREDICT_LIVE_ADVISORY_LOCK_ID = 0x70726564_6c697665  # ascii "predlive"

# ── Single-instance guard state ──────────────────────────────────────────────
# psycopg2 connection, удерживающая advisory lock (отпускается при close).
_advisory_lock_conn: "psycopg2.extensions.connection | None" = None

# ── Schema detection (H2) ───────────────────────────────────────────────────
# Заполняется в _detect_schema(): True если колонка target_second_ms физически
# присутствует в orderbook_snapshots. Если False — будем вычислять локально.
_HAS_TARGET_SECOND_MS: bool | None = None

DB_CONFIG = {
    'host':     os.getenv('POSTGRES_HOST', 'localhost'),
    'port':     int(os.getenv('POSTGRES_PORT', '5432')),
    'dbname':   os.getenv('POSTGRES_DATABASE', 'polygram_v2'),
    'user':     os.getenv('POSTGRES_USER', 'polygram'),
    'password': os.getenv('POSTGRES_PASSWORD', 'polygram'),
}

_engine = create_engine(
    f"postgresql+psycopg2://{DB_CONFIG['user']}:{DB_CONFIG['password']}"
    f"@{DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['dbname']}"
)


_pg_conn: "psycopg2.extensions.connection | None" = None

def _get_connection() -> "psycopg2.extensions.connection":
    global _pg_conn
    try:
        if _pg_conn is None or _pg_conn.closed:
            _pg_conn = psycopg2.connect(**DB_CONFIG)
        elif _pg_conn.status != psycopg2.extensions.STATUS_READY:
            _pg_conn.rollback()
        return _pg_conn
    except Exception:
        _pg_conn = psycopg2.connect(**DB_CONFIG)
        return _pg_conn


# ---------------------------------------------------------------------------
# Safety helpers
# ---------------------------------------------------------------------------

def _safe_liq(amount, price) -> float:
    """USD-ликвидность уровня, безопасная против None и NaN (C3).

    Возвращает 0.0 если любой из аргументов None или NaN. Это критично
    для последующей проверки `liq < bet_now` — иначе NaN<x вернёт False
    и мы пропустим level-2 fallback и не уменьшим bet до фактической ликвидности.
    """
    a = 0.0 if amount is None else float(amount)
    p = 0.0 if price  is None else float(price)
    if not (np.isfinite(a) and np.isfinite(p)):
        return 0.0
    return a * p


def _acquire_single_instance_lock() -> None:
    """PostgreSQL advisory lock против запуска нескольких predict_live.py (C5).

    Лок удерживается через выделенное соединение _advisory_lock_conn, которое
    держится открытым всё время работы процесса. При смерти процесса соединение
    закрывается → лок освобождается автоматически.
    """
    global _advisory_lock_conn
    _advisory_lock_conn = psycopg2.connect(**DB_CONFIG)
    _advisory_lock_conn.autocommit = True
    with _advisory_lock_conn.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_lock(%s)", (PREDICT_LIVE_ADVISORY_LOCK_ID,))
        got = cur.fetchone()[0]
    if not got:
        _advisory_lock_conn.close()
        _advisory_lock_conn = None
        raise RuntimeError(
            "Another predict_live.py instance is already running "
            f"(pg_advisory_lock id={PREDICT_LIVE_ADVISORY_LOCK_ID}). Exiting."
        )
    log.info("[INIT] Advisory lock acquired (single-instance guard)")


def _detect_schema() -> None:
    """Определяет какие опциональные колонки присутствуют в orderbook_snapshots (H2)."""
    global _HAS_TARGET_SECOND_MS
    try:
        with _get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT 1 FROM information_schema.columns
                    WHERE table_name = 'orderbook_snapshots'
                      AND column_name = 'target_second_ms'
                """)
                _HAS_TARGET_SECOND_MS = cur.fetchone() is not None
    except Exception as e:
        log.warning("[INIT] Schema detection failed (%s) — assuming target_second_ms absent", e)
        _HAS_TARGET_SECOND_MS = False
    if _HAS_TARGET_SECOND_MS:
        log.info("[INIT] orderbook_snapshots.target_second_ms — present (from DB)")
    else:
        log.warning(
            "[INIT] orderbook_snapshots.target_second_ms — ABSENT. "
            "Будет вычисляться локально как (ts_ms // 1000) * 1000."
        )


# ---------------------------------------------------------------------------
# DB fetchers (без изменений)
# ---------------------------------------------------------------------------

def fetch_orderbook() -> pd.DataFrame:
    query_market = """
            SELECT market_slug, market_start_ms
            FROM orderbook_snapshots
            ORDER BY market_start_ms DESC
            LIMIT 1
            """
    market_result = pd.read_sql(query_market, _engine)
    if market_result.empty:
        raise ValueError("No markets in orderbook_snapshots table")

    current_market   = market_result['market_slug'].iloc[0]
    market_start_ms  = market_result['market_start_ms'].iloc[0]

    query_check_active = """
            SELECT MAX(ts_ms) as max_ts
            FROM orderbook_snapshots
            WHERE market_slug = %s
            """
    active_result = pd.read_sql(query_check_active, _engine, params=(current_market,))
    if active_result.empty or active_result['max_ts'].iloc[0] is None:
        raise ValueError("No data for current market")

    max_ts     = active_result['max_ts'].iloc[0]
    elapsed_ms = max_ts - market_start_ms
    if elapsed_ms >= 16 * 60 * 1000:
        raise ValueError("Current market has ended (no active market)")

    query = """
            SELECT *
            FROM orderbook_snapshots
            WHERE market_slug = %s
            ORDER BY ts_ms
            """
    return pd.read_sql(query, _engine, params=(current_market,))


def fetch_candles() -> pd.DataFrame:
    query = """
            SELECT id, open_time, open_price, high_price, low_price,
                   close_price, volume, quote_volume, trades,
                   taker_buy_base, taker_buy_quote
            FROM binance_kline_rt
            WHERE open_time >= (SELECT MAX(open_time) FROM binance_kline_rt) - 3 * 60 * 60 * 1000 - 60 * 1000
            ORDER BY open_time
            """
    return pd.read_sql(query, _engine)


def fetch_free_capital() -> float:
    query = """
            SELECT free_capital
            FROM account_balance
            ORDER BY updated_at DESC
            LIMIT 1
            """
    with _get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(query)
            row = cur.fetchone()
    return float(row[0]) if row else 0.0


def fetch_market_state(market_slug: str) -> tuple:
    query = """
            SELECT COALESCE(allocated_amount, 0), direction
            FROM market_allocation
            WHERE market_slug = %s
            """
    with _get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(query, (market_slug,))
            row = cur.fetchone()
    if row is None:
        return 0.0, None
    return float(row[0]), row[1]


def lock_direction(market_slug: str, direction: str) -> None:
    query = """
            UPDATE market_allocation
            SET direction = %s
            WHERE market_slug = %s AND direction IS NULL
            """
    with _get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(query, (direction, market_slug))
        conn.commit()


# ---------------------------------------------------------------------------
# OB helpers
# ---------------------------------------------------------------------------

def _rename_ob_cols(df: pd.DataFrame) -> pd.DataFrame:
    rename = {}
    for col in df.columns:
        new = col.replace('[', '_').replace('].', '_').replace('.', '_')
        if new != col:
            rename[col] = new
    return df.rename(columns=rename)


def _calculate_ob_features(df: pd.DataFrame) -> pd.DataFrame:
    """Вычисляет OB-фичи: mid_price, microprice, imbalance, spread, depth_ratio,
    total_depth, ask_top_share_down, up_ask_dist_50."""
    for drc in ['up', 'down']:
        a0p = df.get(f'asks_0_price_{drc}',  pd.Series(0.0, index=df.index))
        b0p = df.get(f'bids_0_price_{drc}',  pd.Series(0.0, index=df.index))
        a0v = df.get(f'asks_0_amount_{drc}', pd.Series(0.0, index=df.index))
        b0v = df.get(f'bids_0_amount_{drc}', pd.Series(0.0, index=df.index))

        df[f'mid_price_{drc}'] = np.where(
            (a0p != 0) & (b0p != 0), (a0p + b0p) / 2, np.nan,
        )
        df[f'imbalance_basic_depth_1_{drc}'] = (b0v - a0v) / (b0v + a0v).replace(0, np.nan)
        df[f'spread_{drc}'] = np.where(
            (a0p > 0) & (b0p > 0), a0p - b0p, np.nan,
        )

        # Microprice: volume-weighted mid using level-0 only
        _tot = a0v + b0v
        df[f'micro_price_{drc}'] = np.where(
            _tot > 0, (b0p * a0v + a0p * b0v) / _tot, np.nan,
        )

        # Total depth across all 10 levels (bid + ask)
        bid_vol_full = pd.Series(0.0, index=df.index)
        ask_vol_full = pd.Series(0.0, index=df.index)
        for i in range(10):
            bid_vol_full = bid_vol_full + df.get(f'bids_{i}_amount_{drc}', pd.Series(0.0, index=df.index))
            ask_vol_full = ask_vol_full + df.get(f'asks_{i}_amount_{drc}', pd.Series(0.0, index=df.index))
        df[f'total_depth_{drc}'] = bid_vol_full + ask_vol_full

        if drc == 'down':
            df['depth_ratio_down']   = bid_vol_full / ask_vol_full.replace(0, np.nan)
            df['ask_top_share_down'] = a0v / ask_vol_full.replace(0, np.nan)

    df['up_ask_dist_50'] = (
        df.get('asks_0_price_up', pd.Series(0.5, index=df.index)) - 0.5
    ).abs()

    return df


def _rsi_scalar(series: pd.Series, period: int) -> float:
    """RSI(period) last value. EWM-smoothed (Wilder method), matches merger."""
    delta    = series.diff()
    gain     = delta.clip(lower=0)
    loss     = (-delta.clip(upper=0))
    avg_gain = gain.ewm(alpha=1 / period, min_periods=period, adjust=False).mean()
    avg_loss = loss.ewm(alpha=1 / period, min_periods=period, adjust=False).mean()
    last_gain = float(avg_gain.iloc[-1])
    last_loss = float(avg_loss.iloc[-1])
    if not np.isfinite(last_gain) or not np.isfinite(last_loss) or last_loss <= 0:
        return np.nan
    return float(100 - 100 / (1 + last_gain / last_loss))


def _fresh_mid_state() -> dict:
    return dict(st_m=0.0, sy_m=0.0, st2_m=0.0, sty_m=0.0, cnt_m=0, mid_ref=np.nan)


def _add_ob_window_dynamics(df: pd.DataFrame) -> pd.DataFrame:
    """mid_slope_down и mid_slope_up. Инкрементальный OLS, без lookahead."""
    global _ob_dynamics_cache
    df = df.sort_values(['market_start_ms', 'timestamp']).reset_index(drop=True)
    n  = len(df)
    mid_slope_down = np.full(n, np.nan, dtype='float32')
    mid_slope_up   = np.full(n, np.nan, dtype='float32')

    for mkt_start, grp in df.groupby('market_start_ms', sort=False):
        idx    = grp.index.values
        t_ms   = grp['timestamp'].values.astype('datetime64[ms]').astype('int64').astype(float)
        t_norm = (t_ms - t_ms[0]) / 900_000.0
        N_grp  = len(idx)

        cache = _ob_dynamics_cache.get(mkt_start)
        prev_n = 0
        # Проверяем формат кэша (новый формат имеет prev_vals_down/prev_vals_up)
        cache_valid = (
            cache is not None
            and cache['prev_n'] <= N_grp
            and cache.get('t_origin') == t_ms[0]
            and 'prev_vals_down' in cache
        )

        if cache_valid:
            prev_n = cache['prev_n']
            mid_slope_down[idx[:prev_n]] = cache['prev_vals_down']
            mid_slope_up[idx[:prev_n]]   = cache['prev_vals_up']
            state_down = copy.copy(cache['state_down'])
            state_up   = copy.copy(cache['state_up'])
        else:
            state_down = _fresh_mid_state()
            state_up   = _fresh_mid_state()

        mid_v_down = grp['mid_price_down'].values.astype(float)
        mid_v_up   = grp['mid_price_up'].values.astype(float)

        for i in range(prev_n, N_grp):
            idx_val = idx[i]
            t = t_norm[i]

            for mv, state, arr in [
                (mid_v_down[i], state_down, mid_slope_down),
                (mid_v_up[i],   state_up,   mid_slope_up),
            ]:
                if mv > 0 and not np.isnan(mv):
                    if np.isnan(state['mid_ref']):
                        state['mid_ref'] = mv
                    mv_n = mv / state['mid_ref']
                    state['st_m']  += t;    state['sy_m']  += mv_n
                    state['st2_m'] += t*t;  state['sty_m'] += t * mv_n
                    state['cnt_m'] += 1
                if state['cnt_m'] >= 2:
                    denom = state['cnt_m'] * state['st2_m'] - state['st_m'] ** 2
                    if abs(denom) > 1e-12:
                        arr[idx_val] = float(
                            (state['cnt_m'] * state['sty_m'] - state['st_m'] * state['sy_m']) / denom
                        )

        _ob_dynamics_cache[mkt_start] = {
            'prev_n':       N_grp,
            'prev_vals_down': mid_slope_down[idx].copy(),
            'prev_vals_up':   mid_slope_up[idx].copy(),
            'state_down':   copy.copy(state_down),
            'state_up':     copy.copy(state_up),
            't_origin':     t_ms[0],
        }

    df['mid_slope_down'] = mid_slope_down
    df['mid_slope_up']   = mid_slope_up
    return df


def _ref_by_sec(ts_ms: np.ndarray, vals: np.ndarray, sec_lag: float) -> np.ndarray:
    ref_ts = ts_ms - sec_lag * 1000.0
    idxs   = np.searchsorted(ts_ms, ref_ts, side='right') - 1
    result = np.full(len(ts_ms), np.nan)
    valid  = idxs >= 0
    result[valid] = vals[idxs[valid]]
    return result


def _add_ob_time_features(df: pd.DataFrame) -> pd.DataFrame:
    """Только mid_rv_30s_up и mid_rv_30s_down."""
    ts       = df['ts_ms'].values.astype(np.float64)
    dt_index = pd.to_datetime(ts.astype(np.int64), unit='ms')

    for drc in ['up', 'down']:
        mid = df[f'mid_price_{drc}'].values.astype(np.float64)
        log_ret = np.full(len(ts), np.nan)
        with np.errstate(divide='ignore', invalid='ignore'):
            log_ret[1:] = np.where(
                (mid[1:] > 0) & (mid[:-1] > 0),
                np.log(mid[1:] / mid[:-1]),
                np.nan,
            )
        lr_s = pd.Series(log_ret, index=dt_index)
        df[f'mid_rv_30s_{drc}'] = lr_s.rolling('30s', min_periods=2).std().values

    return df


# ---------------------------------------------------------------------------
# BTC feature engineering
# ---------------------------------------------------------------------------

def _compute_btc_last(df: pd.DataFrame) -> dict:
    """Вычисляет BTC фичи ТОЛЬКО для последней строки (без rolling по всему df).

    Каждая фича берётся из минимального хвоста: rolling(W) → tail[-W:].
    Исключение: EWM (dist_ema_300, ema_cross_300_1800) — берём последние 2000 строк.
    """
    df = df.sort_values('timestamp').reset_index(drop=True)
    n  = len(df)
    _c = df['close'].values
    _o = df['open'].values
    _h = df['high'].values
    _l = df['low'].values
    _v = df['volume'].values
    ts = df['timestamp'].iloc[-1]

    HAS_MICRO = 'taker_buy_base' in df.columns

    r: dict = {}

    # ── Скалярные значения без rolling ───────────────────────────────────────
    r['close']       = float(_c[-1])
    r['intrabar_ret'] = float((_c[-1] - _o[-1]) / _o[-1]) if _o[-1] != 0 else np.nan
    r['ret_900']     = float(_c[-1] / _c[-901]  - 1) if n > 900   else np.nan
    r['ret_1800']    = float(_c[-1] / _c[-1801] - 1) if n > 1800  else np.nan
    r['ret_3600']    = float(_c[-1] / _c[-3601] - 1) if n > 3600  else np.nan
    r['ret_10800']   = float(_c[-1] / _c[-10801] - 1) if n > 10800 else np.nan

    # ── Log-returns: хвост 1801 баров (нужен для rvol/skew/kurt до 1800) ──────
    c_tail_1802 = _c[max(0, n - 1802):]
    with np.errstate(divide='ignore', invalid='ignore'):
        lr_1801 = np.where(
            (c_tail_1802[:-1] > 0) & (c_tail_1802[1:] > 0),
            np.log(c_tail_1802[1:] / c_tail_1802[:-1]),
            np.nan,
        )

    # ── parkinson_vol_900 ─────────────────────────────────────────────────────
    w900 = min(900, n)
    hl = np.log(_h[-w900:] / np.where(_l[-w900:] > 0, _l[-w900:], np.nan))
    r['parkinson_vol_900'] = float(np.sqrt(np.nanmean(hl ** 2) / (4 * np.log(2)))) if w900 >= 2 else np.nan

    # ── zscore_900, zscore_1800 ───────────────────────────────────────────────
    c900  = _c[-w900:]
    std900 = float(np.nanstd(c900, ddof=1))
    r['zscore_900'] = float((_c[-1] - np.nanmean(c900)) / std900) if std900 > 0 else np.nan

    w1800 = min(1800, n)
    c1800 = _c[-w1800:]
    std1800 = float(np.nanstd(c1800, ddof=1))
    r['zscore_1800'] = float((_c[-1] - np.nanmean(c1800)) / std1800) if std1800 > 0 else np.nan

    # ── rvol_900, rvol_1800 ───────────────────────────────────────────────────
    r['rvol_900']  = float(np.nanstd(lr_1801[-900:],  ddof=1)) if len(lr_1801) >= 2 else np.nan
    r['rvol_1800'] = float(np.nanstd(lr_1801[-1800:], ddof=1)) if len(lr_1801) >= 2 else np.nan

    # ── bb_width_900, bb_width_1800 ───────────────────────────────────────────
    for w, key in [(900, 'bb_width_900'), (1800, 'bb_width_1800')]:
        c_w  = _c[-min(w, n):]
        _std = float(np.nanstd(c_w, ddof=1))
        _mu  = float(np.nanmean(c_w))
        r[key] = float(4 * _std / _mu) if _mu > 0 and _std > 0 else np.nan

    # ── skew_300, skew_900, kurt_300, kurt_900 ────────────────────────────────
    if len(lr_1801) >= 4:
        lr_s = pd.Series(lr_1801)
        r['skew_300'] = float(lr_s.iloc[-300:].skew()) if len(lr_1801) >= 300 else float(lr_s.skew())
        r['skew_900'] = float(lr_s.iloc[-900:].skew()) if len(lr_1801) >= 900 else float(lr_s.skew())
        r['kurt_300'] = float(lr_s.iloc[-300:].kurt()) if len(lr_1801) >= 300 else float(lr_s.kurt())
        r['kurt_900'] = float(lr_s.iloc[-900:].kurt()) if len(lr_1801) >= 900 else float(lr_s.kurt())
    else:
        r['skew_300'] = r['skew_900'] = r['kurt_300'] = r['kurt_900'] = np.nan

    # ── vol_of_vol_300: std(rvol_60[-300:]) ──────────────────────────────────
    # Нужно 359 log_ret: 60 для первого rvol_60, +299 для остальных 300 точек
    lr_vv = lr_1801[-359:] if len(lr_1801) >= 359 else lr_1801
    if len(lr_vv) >= 61:
        sw = _sliding_window_view(lr_vv, 60)
        rvol_60_arr = np.nanstd(sw, axis=1, ddof=1)
        r['vol_of_vol_300'] = float(np.nanstd(rvol_60_arr[-300:], ddof=1)) if len(rvol_60_arr) >= 2 else np.nan
    else:
        r['vol_of_vol_300'] = np.nan

    # ── EWM path-dependent: dist_ema_300 + dist_ema_1800 + ema_cross ────────
    # H3: span=1800 требует ~3*span = 5400 точек для сходимости (вес начального
    # условия (1-α)^N падает до ~1% только при N≥4147 для α=2/1801).
    # Training (poly_binance_merger_from_db.py) считает EMA на чанке 200k →
    # полностью сошёлся. Live использует tail — берём минимум 5400.
    ema_tail  = df['close'].iloc[-min(5400, n):]
    _ema_300  = float(ema_tail.ewm(span=300,  adjust=False).mean().iloc[-1])
    _ema_1800 = float(ema_tail.ewm(span=1800, adjust=False).mean().iloc[-1])
    r['dist_ema_300']       = float((_c[-1] - _ema_300)  / _ema_300)  if _ema_300  > 0 else np.nan
    r['dist_ema_1800']      = float((_c[-1] - _ema_1800) / _ema_1800) if _ema_1800 > 0 else np.nan
    r['ema_cross_300_1800'] = float((_ema_300 - _ema_1800) / _ema_1800) if _ema_1800 > 0 else np.nan

    # ── donchian_hh_ratio_900 ─────────────────────────────────────────────────
    w900h = min(900, n)
    hh900 = float(np.nanmax(_h[-w900h:]))
    r['donchian_hh_ratio_900'] = float(hh900 / _c[-1]) if _c[-1] > 0 else np.nan

    # ── vw_ret_900 ────────────────────────────────────────────────────────────
    if HAS_MICRO:
        w_vw   = min(901, n)
        c_vw   = df['close'].iloc[-w_vw:]
        lr_arr = np.log(c_vw / c_vw.shift(1)).iloc[1:].values
        v_arr  = _v[-min(900, n):]
        denom  = v_arr.sum()
        r['vw_ret_900'] = float(np.nansum(lr_arr * v_arr) / denom) if denom > 0 else np.nan
    else:
        r['vw_ret_900'] = np.nan

    # ── cum_delta_1800, cum_delta_900, delta_mom_300, norm_delta_900, net_taker_flow_900
    if HAS_MICRO:
        tb    = df['taker_buy_base'].values
        delta = tb - (_v - tb)
        r['cum_delta_1800'] = float(delta[-min(1800, n):].sum())
        r['cum_delta_900']  = float(delta[-min(900,  n):].sum())

        w300_a = min(300, n)
        w600_a = min(600, n)
        cum_now  = float(delta[-w300_a:].sum())
        prev_end = n - w300_a
        cum_prev = float(delta[max(0, n - w600_a):prev_end].sum()) if prev_end > 0 else np.nan
        r['delta_mom_300'] = float(cum_now - cum_prev) if not np.isnan(cum_prev) else np.nan

        vol_sum_900 = float(_v[-min(900, n):].sum())
        r['norm_delta_900'] = float(r['cum_delta_900'] / vol_sum_900) if vol_sum_900 > 0 else np.nan

        if 'taker_buy_quote' in df.columns and 'quote_volume' in df.columns:
            tbq      = df['taker_buy_quote'].values
            qv       = df['quote_volume'].values
            net_flow = tbq - (qv - tbq)
            r['net_taker_flow_900'] = float(net_flow[-min(900, n):].sum())
        else:
            r['net_taker_flow_900'] = np.nan
    else:
        r['cum_delta_1800']    = np.nan
        r['cum_delta_900']     = np.nan
        r['delta_mom_300']     = np.nan
        r['norm_delta_900']    = np.nan
        r['net_taker_flow_900'] = np.nan

    # ── session_us ────────────────────────────────────────────────────────────
    r['session_us'] = int(13 <= ts.hour < 22)

    # ── dist_to_15min_open ────────────────────────────────────────────────────
    ts_floor = ts.floor('15min')
    interval = df[df['timestamp'] >= ts_floor]
    if not interval.empty and interval['open'].iloc[0] > 0:
        r['dist_to_15min_open'] = float(_c[-1] / interval['open'].iloc[0] - 1)
    else:
        r['dist_to_15min_open'] = np.nan

    return r


# _get_btc_features и _calculate_btc_features оставляем для обратной совместимости
# (используются в compute_features / predict_from_db)
def _get_btc_features(btc_df: pd.DataFrame) -> pd.DataFrame:
    global _btc_cache
    df_sorted = btc_df.sort_values('timestamp').reset_index(drop=True)
    last_ts   = df_sorted['timestamp'].iloc[-1]
    first_ts  = df_sorted['timestamp'].iloc[0]

    if (_btc_cache['last_ts_ms'] is not None and
            _btc_cache['last_ts_ms'] == last_ts and
            _btc_cache['first_ts_ms'] == first_ts):
        return _btc_cache['computed']

    tail = df_sorted.iloc[-_BTC_WARMUP:].reset_index(drop=True) \
        if len(df_sorted) > _BTC_WARMUP else df_sorted
    computed = _calculate_btc_features(tail)
    _btc_cache = {'last_ts_ms': last_ts, 'first_ts_ms': first_ts, 'computed': computed}
    return computed


def _calculate_btc_features(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy().sort_values('timestamp').reset_index(drop=True)
    _ts = df['timestamp']
    _o, _h, _l, _c = df['open'], df['high'], df['low'], df['close']
    _v       = df['volume']
    _log_ret = np.log(_c / _c.shift(1))
    HAS_MICRO = all(c in df.columns for c in ['taker_buy_base', 'quote_volume'])
    if HAS_MICRO:
        _taker_buy = df['taker_buy_base']
        _delta     = _taker_buy - (_v - _taker_buy)
    new_cols = {}
    new_cols['ret_3600']      = _c.pct_change(3600)
    new_cols['ret_10800']     = _c.pct_change(10800)
    new_cols['intrabar_ret']  = (_c - _o) / _o
    new_cols['parkinson_vol_900'] = np.sqrt((np.log(_h / _l) ** 2).rolling(900).mean() / (4 * np.log(2)))
    new_cols['zscore_900']    = (_c - _c.rolling(900).mean()) / _c.rolling(900).std().replace(0, np.nan)
    new_cols['kurt_300']      = _log_ret.rolling(300).kurt()
    _ema_300 = _c.ewm(span=300, adjust=False).mean()
    new_cols['dist_ema_300']  = (_c - _ema_300) / _ema_300
    new_cols['vw_ret_900']    = ((_log_ret * _v).rolling(900).sum() / _v.rolling(900).sum().replace(0, np.nan)) if HAS_MICRO else np.nan
    new_cols['cum_delta_1800']  = _delta.rolling(1800).sum() if HAS_MICRO else np.nan
    new_cols['delta_mom_300']   = _delta.rolling(300).sum().diff(300) if HAS_MICRO else np.nan
    _ts_sec   = _ts.astype('int64') // 10 ** 9
    new_cols['session_us']    = (((_ts_sec // 3600) % 24 >= 13) & ((_ts_sec // 3600) % 24 < 22)).astype(np.int8)
    _rounded  = _ts.dt.floor('15min')
    new_cols['dist_to_15min_open'] = _c / _rounded.map(df.groupby(_rounded)['open'].first()).replace(0, np.nan) - 1
    result = pd.concat([df, pd.DataFrame(new_cols)], axis=1)
    result.replace([np.inf, -np.inf], np.nan, inplace=True)
    return result


# ---------------------------------------------------------------------------
# Poly preprocessor
# ---------------------------------------------------------------------------

def _prepare_poly(poly_df: pd.DataFrame, market_start_ms: int = None) -> pd.DataFrame:
    df = poly_df.copy()

    if 'Unnamed: 0' in df.columns:
        df = df.rename(columns={'Unnamed: 0': 'ts_ms'})
        df = _rename_ob_cols(df)

    market_start = market_start_ms if market_start_ms is not None else int(df['market_start_ms'].iloc[0])
    df['market_start_ms'] = market_start
    df['elapsed_min'] = (df['ts_ms'] - market_start) / 60_000

    df = _calculate_ob_features(df)

    df['timestamp'] = pd.to_datetime(df['ts_ms'], unit='ms')

    df = _add_ob_window_dynamics(df)
    df = _add_ob_time_features(df)

    # Per-market фичи
    te = ((df['ts_ms'] - market_start) / (15 * 60_000)).clip(lower=0, upper=1)

    # open_imbalance_down
    _i0_down = df['imbalance_basic_depth_1_down'].iloc[0]
    df['open_imbalance_down'] = float(_i0_down) if not np.isnan(_i0_down) else np.nan

    # drift_x_time_down
    _open_mid_down = df['mid_price_down'].iloc[0]
    if _open_mid_down > 0 and not np.isnan(_open_mid_down):
        _drift_down = df['mid_price_down'] / _open_mid_down - 1
    else:
        _drift_down = pd.Series(np.nan, index=df.index)
    df['drift_x_time_down'] = _drift_down * te

    # imb_pos_frac_up
    _imb_up = df['imbalance_basic_depth_1_up']
    _pos_cum   = (_imb_up > 0).where(_imb_up.notna(), False).cumsum()
    _total_cnt = _imb_up.notna().cumsum()
    df['imb_pos_frac_up'] = _pos_cum / _total_cnt.replace(0, np.nan)

    # Фильтр окна входа
    df = df[(df['elapsed_min'] >= ENTRY_MIN_ELAPSED) & (df['elapsed_min'] < ENTRY_MAX_ELAPSED)]
    if df.empty:
        raise ValueError("No rows in the observation window.")

    if 'final_dir' in df.columns:
        df = df.drop(columns=['final_dir'])

    return df.iloc[[-1]].reset_index(drop=True)


# ---------------------------------------------------------------------------
# DB format preprocessors (без изменений)
# ---------------------------------------------------------------------------

def parse_ob_from_db(ob_df: pd.DataFrame) -> tuple:
    slug = ob_df['market_slug'].iloc[0]
    try:
        market_start_ms = int(slug.split('-')[-1]) * 1000
    except (ValueError, IndexError):
        market_start_ms = None

    OB_COLS = []
    for i in range(10):
        OB_COLS.extend([
            f'asks[{i}].amount.up',   f'asks[{i}].price.up',
            f'bids[{i}].amount.up',   f'bids[{i}].price.up',
            f'asks[{i}].amount.down', f'asks[{i}].price.down',
            f'bids[{i}].amount.down', f'bids[{i}].price.down',
        ])

    rows = []
    for ts, snap in ob_df.groupby('fetched_at'):
        row = {'Unnamed: 0': ts}
        for col in OB_COLS:
            row[col] = 0.0

        for outcome in ['up', 'down']:
            for side in ['bid', 'ask']:
                subset = snap[(snap['outcome'] == outcome) & (snap['side'] == side)]
                ascending = (side == 'ask')
                subset = subset.sort_values('price', ascending=ascending).head(10)
                side_key = f'{side}s'
                for k, (price, size) in enumerate(zip(subset['price'].tolist(), subset['size'].tolist())):
                    row[f'{side_key}[{k}].price.{outcome}']  = price
                    row[f'{side_key}[{k}].amount.{outcome}'] = size

        rows.append(row)

    wide_df = pd.DataFrame(rows)[['Unnamed: 0'] + OB_COLS]
    return wide_df, market_start_ms


def _regularize_btc_1s(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return df.copy()

    out = df.copy().sort_values('timestamp').drop_duplicates('timestamp', keep='last').reset_index(drop=True)

    numeric_cols = ['open_time', 'open', 'high', 'low', 'close', 'volume',
                    'quote_volume', 'trades', 'taker_buy_base', 'taker_buy_quote']
    for col in numeric_cols:
        if col in out.columns:
            out[col] = pd.to_numeric(out[col], errors='coerce')

    full_index = pd.date_range(out['timestamp'].iloc[0], out['timestamp'].iloc[-1], freq='1s')
    out = out.set_index('timestamp').reindex(full_index)
    out.index.name = 'timestamp'

    if 'close' in out.columns:
        out['close'] = out['close'].ffill().bfill()
        for col in ['open', 'high', 'low']:
            if col in out.columns:
                out[col] = out[col].fillna(out['close'])

    for col in ['volume', 'quote_volume', 'taker_buy_base', 'taker_buy_quote']:
        if col in out.columns:
            out[col] = out[col].fillna(0.0)

    if 'trades' in out.columns:
        out['trades'] = out['trades'].fillna(0).astype('int64')

    out = out.reset_index()
    out['open_time'] = out['timestamp'].astype('datetime64[ms]').astype('int64')
    return out


def parse_candles_from_db(candles_df: pd.DataFrame) -> pd.DataFrame:
    df = candles_df.copy()
    df = df.rename(columns={
        'open_price':  'open',
        'high_price':  'high',
        'low_price':   'low',
        'close_price': 'close',
    })
    df = df.drop(columns=['id'], errors='ignore')
    df['open_time'] = pd.to_numeric(df['open_time'], errors='coerce')
    df = df.dropna(subset=['open_time']).copy()
    df['open_time'] = df['open_time'].astype('int64')
    df['timestamp'] = pd.to_datetime(df['open_time'], unit='ms', utc=True).dt.tz_localize(None)
    for col in ['open', 'high', 'low', 'close', 'volume', 'quote_volume',
                'trades', 'taker_buy_base', 'taker_buy_quote']:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors='coerce')
    for col in ['taker_buy_base', 'taker_buy_quote']:
        if col not in df.columns:
            df[col] = 0.0
    return _regularize_btc_1s(df)


# ---------------------------------------------------------------------------
# Feature computation
# ---------------------------------------------------------------------------

def compute_features(
        poly_df: pd.DataFrame,
        btc_df: pd.DataFrame,
        market_start_ms: int = None,
) -> pd.DataFrame:
    poly = _prepare_poly(poly_df, market_start_ms=market_start_ms)
    market_start = market_start_ms if market_start_ms is not None else int(poly['market_start_ms'].iloc[0])

    btc = _get_btc_features(btc_df)

    # btc_trend300_at_start = dist_ema_300 at the moment of market start (no leakage)
    _mkt_start_ts     = pd.to_datetime(market_start, unit='ms')
    _btc_before_start = btc[btc['timestamp'] <= _mkt_start_ts]
    if not _btc_before_start.empty:
        _btc_trend300_at_start = float(_btc_before_start.iloc[-1].get('dist_ema_300', np.nan))
    else:
        _btc_trend300_at_start = np.nan

    # Merge: single poly row gets the latest BTC candle at or before its timestamp
    row = pd.merge_asof(poly, btc, on='timestamp', direction='backward')

    if 'open_time' in btc_df.columns:
        _last_open_time_ms = int(btc_df['open_time'].iloc[-1])
    else:
        _last_open_time_ms = int(pd.Timestamp(btc_df['timestamp'].iloc[-1]).timestamp() * 1000)
    row['close_time_ms'] = _last_open_time_ms + 999

    row['btc_trend300_at_start'] = _btc_trend300_at_start

    return row


# ---------------------------------------------------------------------------
# Main prediction function (без изменений)
# ---------------------------------------------------------------------------

def predict(
        poly_df: pd.DataFrame,
        btc_df: pd.DataFrame,
        market_start_ms: int = None,
        capital: float = 0,
        distributed: float = 0,
        locked_direction: str = None,
        tick_start_ms: int = None,
        _precomputed_features: 'pd.DataFrame | None' = None,
) -> dict:
    _now_ms          = tick_start_ms if tick_start_ms is not None else int(time.time() * 1000)
    _ms_into_second  = _now_ms % 1000

    if 'ts_ms' in poly_df.columns:
        _ob_ts_ms = int(poly_df['ts_ms'].iloc[-1])
    elif 'Unnamed: 0' in poly_df.columns:
        _ob_ts_ms = int(poly_df['Unnamed: 0'].iloc[-1])
    else:
        _ob_ts_ms = None

    # binance_kline содержит только ЗАВЕРШЁННЫЕ свечи (агрегированные из aggTrades).
    # aggTrade-свеча T-1 финализируется ~T+130мс. Предиктор файрится на T+150мс.
    # Staleness = сколько мс прошло с закрытия свечи на момент предсказания (~151ms).
    # OB может быть старше свечи T-1 (приходит ~каждые 1.6с), поэтому используем
    # _now_ms как референс вместо _ob_ts_ms, чтобы избежать отрицательного staleness.
    _btc_open_time: int | None = None
    if 'open_time' in btc_df.columns and not btc_df.empty:
        _matched = btc_df[btc_df['open_time'] <= _now_ms]
        if not _matched.empty:
            _btc_open_time    = int(_matched['open_time'].iloc[-1])
            _candle_close_ms  = _btc_open_time + 999
        else:
            _btc_open_time    = int(btc_df['open_time'].iloc[-1])
            _candle_close_ms  = _btc_open_time + 999
    elif 'timestamp' in btc_df.columns and not btc_df.empty:
        _candle_close_ms = int(pd.Timestamp(btc_df['timestamp'].iloc[-1]).timestamp() * 1000) + 999
    else:
        _candle_close_ms = None

    if _candle_close_ms is None:
        _staleness_ms = 0
        _stale        = True
    else:
        _staleness_ms = _now_ms - _candle_close_ms   # age of BTC data at prediction time
        _TIMING_MAX    = 300   # Phase 2 стартует на T+200ms, даём запас до T+350ms
        _STALENESS_MAX = 250   # staleness на T+200ms ≈ 201ms; запас до 350ms
        _timing_ok    = _ms_into_second <= _TIMING_MAX
        _freshness_ok = 0 <= _staleness_ms <= _STALENESS_MAX
        _stale        = not (_timing_ok and _freshness_ok)

    if _stale:
        reason = []
        if _ms_into_second > _TIMING_MAX:
            reason.append(f"timing={_ms_into_second}ms > {_TIMING_MAX}ms")
        if not (0 <= _staleness_ms <= _STALENESS_MAX):
            reason.append(f"staleness={_staleness_ms}ms not in 0..{_STALENESS_MAX}ms")
        _skip_reason = ', '.join(reason)
        log.warning("[SKIP] %s", _skip_reason)
        return {
            'prob_up':          float('nan'),
            'rows_predicted':   0,
            'up_bid':           float('nan'), 'up_ask':   float('nan'),
            'down_bid':         float('nan'), 'down_ask': float('nan'),
            'should_trade':     False,
            'trade_dir':        None,
            'trade_price':      None,
            'buy_amount':       0.0,
            'edge_up':          float('nan'),
            'edge_down':        float('nan'),
            'skip_reason':      _skip_reason,
            'staleness_ms':     _staleness_ms,
            'btc_open_time':    _btc_open_time,
            'ob_ts_ms':         _ob_ts_ms,
            'ms_into_second':   _ms_into_second,
        }

    if _precomputed_features is not None:
        feature_row = _precomputed_features
    else:
        feature_row = compute_features(poly_df, btc_df, market_start_ms=market_start_ms)

    if 'ts_ms' in poly_df.columns:
        log.debug("[OB] %d snapshots, ts_range=[%s, %s]",
                  len(poly_df), poly_df['ts_ms'].iloc[0], poly_df['ts_ms'].iloc[-1])

    last     = feature_row.iloc[0]
    bid_up   = last['bids_0_price_up']
    ask_up   = last['asks_0_price_up']
    bid_down = last['bids_0_price_down']
    ask_down = last['asks_0_price_down']

    log.debug("[OB] last prices: UP bid=%s ask=%s | DOWN bid=%s ask=%s",
              bid_up, ask_up, bid_down, ask_down)

    ask_up_1   = float(last.get('asks_1_price_up',    np.nan))
    ask_down_1 = float(last.get('asks_1_price_down',  np.nan))
    # Ликвидность через _safe_liq — гарантирует 0.0 вместо NaN при пропусках (C3).
    liq_up_0   = _safe_liq(last.get('asks_0_amount_up'),   last.get('asks_0_price_up'))
    liq_down_0 = _safe_liq(last.get('asks_0_amount_down'), last.get('asks_0_price_down'))
    liq_up_1   = _safe_liq(last.get('asks_1_amount_up'),   last.get('asks_1_price_up'))
    liq_down_1 = _safe_liq(last.get('asks_1_amount_down'), last.get('asks_1_price_down'))

    if _model is None:
        raise RuntimeError(f"Model not loaded. Check MODEL_PATH: {MODEL_PATH}")
    model    = _model
    features = _model_features

    missing = [c for c in features if c not in feature_row.columns]
    if missing:
        log.warning("[WARN] %d feature(s) missing from feature_row, filling NaN: %s",
                    len(missing), missing[:10])
        for _col in missing:
            feature_row[_col] = np.nan

    X       = feature_row[features]
    _X_dict = {col: float(X.iloc[0][col]) for col in X.columns}

    _nan_feats = X.columns[X.iloc[0].isna()].tolist()

    # ── H1: Must-have NaN check ────────────────────────────────────────────
    # Если NaN попал в одну из must-have фичей — прогноз бессмысленный,
    # даже если общее количество NaN < 4. См. MUST_HAVE_FEATURES вверху файла.
    _must_nan = [c for c in _nan_feats if c in MUST_HAVE_FEATURES]
    if _must_nan:
        log.warning(
            "[SKIP] must-have NaN feature(s): %s — model input is invalid, skipping",
            _must_nan,
        )
        return {
            'prob_up':        float('nan'),
            'rows_predicted': 0,
            'up_bid':   float(last.get('bids_0_price_up',   float('nan'))),
            'up_ask':   float(last.get('asks_0_price_up',   float('nan'))),
            'down_bid': float(last.get('bids_0_price_down', float('nan'))),
            'down_ask': float(last.get('asks_0_price_down', float('nan'))),
            'should_trade': False,
            'trade_dir':    None,
            'trade_price':  None,
            'buy_amount':   0.0,
            'skip_reason':  f"must_have_nan({','.join(_must_nan)})",
            'staleness_ms':  _staleness_ms,
            'btc_open_time': _btc_open_time,
            'ob_ts_ms':      _ob_ts_ms,
            'ms_into_second': _ms_into_second,
        }

    if _nan_feats:
        # Все NaN в X — это NaN в реальных фичах модели (features = pkl features), все критичны
        _critical_nan = _nan_feats
        _total_nan    = len(_nan_feats)
        if _critical_nan:
            _sample = ', '.join(_critical_nan[:5]) + (f" ... +{len(_critical_nan)-5} more" if len(_critical_nan) > 5 else "")
            if len(_critical_nan) > 3:
                log.warning("[SKIP] %d critical NaN features — skipping. Sample: %s",
                            len(_critical_nan), _sample)
                return {
                    'prob_up':      float('nan'),
                    'rows_predicted': 0,
                    'up_bid':   float(last.get('bids_0_price_up',   float('nan'))),
                    'up_ask':   float(last.get('asks_0_price_up',   float('nan'))),
                    'down_bid': float(last.get('bids_0_price_down', float('nan'))),
                    'down_ask': float(last.get('asks_0_price_down', float('nan'))),
                    'should_trade': False,
                    'trade_dir':    None,
                    'trade_price':  None,
                    'buy_amount':   0.0,
                    'skip_reason':  f"too_many_nan({len(_critical_nan)})",
                    'staleness_ms':  _staleness_ms,
                    'btc_open_time': _btc_open_time,
                    'ob_ts_ms':      _ob_ts_ms,
                    'ms_into_second': _ms_into_second,
                }
            else:
                log.warning("[WARN] %d critical NaN / %d total — proceeding: %s",
                            len(_critical_nan), _total_nan, _sample)

    if hasattr(model, 'predict_proba'):
        raw_prob = float(model.predict_proba(X)[0][1])
    else:
        raw_prob = float(model.predict(X)[0])

    if np.isnan(raw_prob):
        log.error("[MODEL] returned NaN probability — falling back to 0.5")
        raw_prob = 0.5

    if _calibrator is not None:
        _logit_prob = float(np.log(np.clip(raw_prob, 1e-7, 1-1e-7) / (1 - np.clip(raw_prob, 1e-7, 1-1e-7))))
        if hasattr(_calibrator, 'transform'):
            prob_up = float(_calibrator.transform(np.array([raw_prob]))[0])
        elif hasattr(_calibrator, 'predict_proba'):
            prob_up = float(_calibrator.predict_proba(np.array([[_logit_prob]]))[0][1])
        elif hasattr(_calibrator, 'predict'):
            prob_up = float(_calibrator.predict(np.array([[_logit_prob]]))[0])
        else:
            raise TypeError(f"Unsupported calibrator type: {type(_calibrator).__name__}")
    else:
        prob_up = raw_prob

    if np.isnan(prob_up):
        prob_up = raw_prob if not np.isnan(raw_prob) else 0.5

    prob_down = 1.0 - prob_up

    def _ce(ask: float) -> float:
        return ask * (1.0 + FEE_FACTOR * (ask * (1.0 - ask)) ** 2)

    ce_up   = _ce(ask_up)   if not np.isnan(ask_up)   else float('nan')
    ce_down = _ce(ask_down) if not np.isnan(ask_down) else float('nan')

    raw_edge_up   = prob_up   - ce_up
    raw_edge_down = prob_down - ce_down

    current_elapsed_min = float(feature_row.iloc[0]['elapsed_min'])
    in_entry_window = ENTRY_MIN_ELAPSED <= current_elapsed_min <= ENTRY_MAX_ELAPSED

    up_price_ok   = not np.isnan(ask_up)   and PRICE_MIN <= ask_up   <= PRICE_MAX
    down_price_ok = not np.isnan(ask_down) and PRICE_MIN <= ask_down <= PRICE_MAX

    if locked_direction is not None:
        if locked_direction == 'up':
            if raw_edge_up > MIN_EDGE and up_price_ok:
                _signal_dir = 'up';   _signal_price = ask_up;   _signal_edge = raw_edge_up
            else:
                _signal_dir = None;   _signal_price = None;     _signal_edge = 0.0
        else:
            if raw_edge_down > MIN_EDGE and down_price_ok:
                _signal_dir = 'down'; _signal_price = ask_down; _signal_edge = raw_edge_down
            else:
                _signal_dir = None;   _signal_price = None;     _signal_edge = 0.0
    elif raw_edge_up >= raw_edge_down:
        if raw_edge_up > MIN_EDGE and up_price_ok:
            _signal_dir = 'up';   _signal_price = ask_up;   _signal_edge = raw_edge_up
        else:
            _signal_dir = None;   _signal_price = None;     _signal_edge = 0.0
    else:
        if raw_edge_down > MIN_EDGE and down_price_ok:
            _signal_dir = 'down'; _signal_price = ask_down; _signal_edge = raw_edge_down
        else:
            _signal_dir = None;   _signal_price = None;     _signal_edge = 0.0

    should_trade = bool(_signal_dir is not None and in_entry_window)

    bet_now      = 0.0
    kelly_result = {}

    if should_trade and (capital > 0 or distributed > 0):
        total_bankroll = capital + distributed
        _ce_price  = _ce(_signal_price) if _signal_price is not None else float('nan')
        kelly_full = _signal_edge / (1.0 - _ce_price) if (_signal_price is not None and _ce_price < 1) else 0.0
        kelly_f    = KELLY_MULTIPLIER * kelly_full

        max_position = MAX_MARKET_FRACTION * total_bankroll
        room         = max(max_position - distributed, 0.0)
        snap_budget  = min(kelly_f, MAX_MARKET_FRACTION) * total_bankroll
        bet_now      = min(snap_budget, room)
        bet_now      = min(bet_now, float(capital))
        # Скейлим ставку на цену токена — меньше денег на маловероятные исходы.
        bet_now      = bet_now * float(_signal_price)
        if bet_now < MIN_BET_USD:
            bet_now = 0.0

        _exec_price = _signal_price

        if bet_now > 0:
            liq0     = liq_up_0   if _signal_dir == 'up' else liq_down_0
            liq1     = liq_up_1   if _signal_dir == 'up' else liq_down_1
            ask0     = ask_up     if _signal_dir == 'up' else ask_down
            ask1     = ask_up_1   if _signal_dir == 'up' else ask_down_1
            prob_drc = prob_up    if _signal_dir == 'up' else prob_down

            if liq0 < bet_now:
                spent_0   = min(liq0, bet_now)
                remaining = bet_now - spent_0
                ce_ask1   = _ce(ask1) if (not np.isnan(ask1) and 0 < ask1 < 1) else float('nan')
                edge_at_1 = prob_drc - ce_ask1 if np.isfinite(ce_ask1) else -np.inf
                price_ok_1 = not np.isnan(ask1) and PRICE_MIN <= ask1 <= PRICE_MAX

                if edge_at_1 > LEVEL2_MIN_EDGE and price_ok_1:
                    spent_1     = min(remaining, liq1)
                    bet_now     = spent_0 + spent_1
                    # C2: взвешенная средняя exec_price (раньше тут было ask1 — неверно).
                    # contracts = $ / price (учитывает реальное число купленных контрактов).
                    if bet_now > 0 and ask0 > 0 and ask1 > 0:
                        contracts   = (spent_0 / ask0) + (spent_1 / ask1)
                        _exec_price = bet_now / contracts if contracts > 0 else ask0
                    else:
                        _exec_price = ask0
                else:
                    bet_now     = spent_0
                    _exec_price = ask0   # явно фиксируем — только level-0

                if bet_now < MIN_BET_USD:
                    bet_now      = 0.0
                    should_trade = False

        kelly_result = {
            'direction':      _signal_dir,
            'kelly_fraction': round(kelly_f, 6),
            'snap_budget':    round(snap_budget, 4),
            'max_position':   round(max_position, 4),
            'room':           round(room, 4),
            'distributed':    distributed,
            'bet_now':        round(bet_now, 4),
            'exec_price':     round(_exec_price, 4) if _exec_price is not None else None,
            'free_capital':   capital,
            'total_bankroll': total_bankroll,
        }

        log.info(
            "[KELLY] dir=%s edge=%.4f kelly_full=%.4f kelly_f=%.4f "
            "snap=$%.2f room=$%.2f cap=$%.2f bet=$%.2f",
            _signal_dir.upper(), _signal_edge, kelly_full, kelly_f,
            snap_budget, room, capital, bet_now,
        )

    if bet_now == 0:
        should_trade = False

    bet_now_final = kelly_result.get('bet_now', 0.0)
    exec_price    = kelly_result.get('exec_price', _signal_price)

    log.info(
        "[PRED] P(up)=%.4f UP ask=%.4f bid=%.4f ok=%s | DOWN ask=%.4f bid=%.4f ok=%s | "
        "edge_up=%.4f edge_down=%.4f elapsed=%.2fmin win_ok=%s",
        prob_up, ask_up, bid_up, up_price_ok, ask_down, bid_down, down_price_ok,
        raw_edge_up, raw_edge_down, current_elapsed_min, in_entry_window,
    )
    if should_trade:
        log.info("[TRADE] OPEN %s @ %.4f BUY $%.2f",
                 str(_signal_dir).upper(), exec_price, bet_now_final)

    _skip_reason = None
    if not should_trade and _signal_dir is None:
        if not in_entry_window:
            _skip_reason = f"out_of_window({current_elapsed_min:.2f}min)"
        elif not up_price_ok and not down_price_ok:
            _skip_reason = "price_out_of_range"
        else:
            _skip_reason = f"no_edge(up={raw_edge_up:.4f},down={raw_edge_down:.4f})"

    return {
        'prob_up':          prob_up,
        'rows_predicted':   1,
        'up_bid':           float(bid_up),   'up_ask':   float(ask_up),
        'down_bid':         float(bid_down), 'down_ask': float(ask_down),
        'should_trade':     should_trade,
        'trade_dir':        _signal_dir,
        'trade_price':      exec_price,
        'buy_amount':       bet_now_final,
        'edge_up':          float(raw_edge_up)   if not np.isnan(raw_edge_up)   else None,
        'edge_down':        float(raw_edge_down) if not np.isnan(raw_edge_down) else None,
        'skip_reason':      _skip_reason,
        '_feature_vec':     _X_dict,
        'staleness_ms':     _staleness_ms,
        'btc_open_time':    _btc_open_time,
        'ob_ts_ms':         _ob_ts_ms,
        'ms_into_second':   _ms_into_second,
        **kelly_result,
    }


def predict_from_db(
        ob_raw: pd.DataFrame,
        candles_raw: pd.DataFrame,
        capital: float = 0.0,
        distributed: float = 0.0,
        locked_direction: str = None,
) -> dict:
    poly_wide, market_start_ms = parse_ob_from_db(ob_raw)
    btc_candles = parse_candles_from_db(candles_raw)
    return predict(
        poly_wide, btc_candles,
        market_start_ms=market_start_ms,
        capital=capital,
        distributed=distributed,
        locked_direction=locked_direction,
    )


# ---------------------------------------------------------------------------
# Predictions table
# ---------------------------------------------------------------------------

CREATE_TABLE_SQL = """
                   CREATE TABLE IF NOT EXISTS predictions (
                       id              SERIAL PRIMARY KEY,
                       created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                       market_slug     VARCHAR(100) NOT NULL,
                       prob_up         NUMERIC(8,6) NOT NULL,
                       rows_predicted  INTEGER NOT NULL,
                       up_bid          NUMERIC(6,4) NOT NULL,
                       up_ask          NUMERIC(6,4) NOT NULL,
                       down_bid        NUMERIC(6,4) NOT NULL,
                       down_ask        NUMERIC(6,4) NOT NULL,
                       should_trade    BOOLEAN NOT NULL,
                       trade_dir       VARCHAR(4),
                       trade_price     NUMERIC(6,4),
                       kelly_fraction  NUMERIC(10,6),
                       free_capital    NUMERIC(14,4),
                       distributed     NUMERIC(14,4),
                       total_bankroll  NUMERIC(14,4),
                       target_dollars  NUMERIC(14,4),
                       buy_amount      NUMERIC(14,4) NOT NULL DEFAULT 0
                   );
                   CREATE INDEX IF NOT EXISTS predictions_created_at_desc_idx
                       ON predictions (created_at DESC);
                   """

CREATE_MARKET_OUTCOMES_SQL = """
                             CREATE TABLE IF NOT EXISTS market_outcomes (
                                 id               SERIAL PRIMARY KEY,
                                 market_slug      VARCHAR(100) NOT NULL UNIQUE,
                                 market_start_ms  BIGINT NOT NULL,
                                 outcome          SMALLINT,
                                 final_up_price   NUMERIC(6,4),
                                 final_down_price NUMERIC(6,4),
                                 recorded_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
                             );
                             CREATE INDEX IF NOT EXISTS market_outcomes_start_ms_idx
                                 ON market_outcomes (market_start_ms DESC);
                             """

CREATE_PREDICTION_FEATURES_SQL = """
    CREATE TABLE IF NOT EXISTS prediction_features (
        prediction_id  INTEGER PRIMARY KEY REFERENCES predictions(id) ON DELETE CASCADE,
        features_json  JSONB NOT NULL,
        created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
    CREATE INDEX IF NOT EXISTS prediction_features_created_at_idx
        ON prediction_features (created_at DESC);
"""

# Полный лог каждого тика: тайминг, свежесть данных, сигнал, причина пропуска.
# Одна строка = один вызов predict_live(). Удобно джойнить с predictions по prediction_id.
CREATE_TICK_LOG_SQL = """
    CREATE TABLE IF NOT EXISTS tick_log (
        id                  BIGSERIAL PRIMARY KEY,
        -- время
        t_tick_start        BIGINT NOT NULL,
        t_ob_fetched        BIGINT,
        t_features_done     BIGINT,
        t_model_done        BIGINT,
        t_saved             BIGINT,
        -- длительности (мс)
        dur_cache_fetch_ms  INTEGER,
        dur_features_ms     INTEGER,
        dur_model_ms        INTEGER,
        dur_save_ms         INTEGER,
        dur_total_ms        INTEGER,
        -- рынок
        market_slug         TEXT NOT NULL,
        market_start_ms     BIGINT,
        elapsed_min         NUMERIC(6,3),
        -- свежесть ОБ
        ob_ts_ms            BIGINT,
        ob_age_ms           INTEGER,
        ob_lateness_ms      INTEGER,
        ob_rows             INTEGER,
        ms_into_second      INTEGER,
        -- свежесть BTC
        btc_open_time       BIGINT,
        btc_candle_age_ms   INTEGER,
        btc_save_latency_ms INTEGER,
        staleness_ms        INTEGER,
        -- выход модели
        prob_up             NUMERIC(8,6),
        edge_up             NUMERIC(8,6),
        edge_down           NUMERIC(8,6),
        should_trade        BOOLEAN,
        trade_dir           TEXT,
        trade_price         NUMERIC(6,4),
        buy_amount          NUMERIC(14,4),
        -- причина пропуска (NULL = торговал или нет сигнала)
        skip_reason         TEXT,
        -- FK на predictions
        prediction_id       INTEGER
    );
    CREATE INDEX IF NOT EXISTS tick_log_t_tick_start_idx ON tick_log (t_tick_start DESC);
    CREATE INDEX IF NOT EXISTS tick_log_market_slug_idx  ON tick_log (market_slug);
"""


# Сжатый лог тиков (C1): создавалась внешне, теперь создаём здесь же.
# Содержит тайминги и свежесть данных — нужна для онлайн-мониторинга и SLA.
CREATE_PREDICTIONS_SLIM_SQL = """
    CREATE TABLE IF NOT EXISTS predictions_slim (
        id                   BIGSERIAL PRIMARY KEY,
        market_slug          TEXT      NOT NULL,
        market_start_ms      BIGINT,
        tick_start_ms        BIGINT,
        ms_into_second       INTEGER,
        total_tick_ms        INTEGER,
        btc_open_time        BIGINT,
        btc_candle_age_ms    INTEGER,
        btc_save_latency_ms  INTEGER,
        btc_saved_at_ms      BIGINT,
        ob_ts_ms             BIGINT,
        ob_age_ms            INTEGER,
        ob_rows              INTEGER,
        cache_fetch_ms       INTEGER,
        feature_ms           INTEGER,
        model_ms             INTEGER,
        prob_up              NUMERIC(8,6),
        staleness_ms         INTEGER,
        should_trade         BOOLEAN,
        trade_dir            TEXT,
        buy_amount           NUMERIC(14,4),
        up_bid               NUMERIC(6,4),
        up_ask               NUMERIC(6,4),
        down_bid             NUMERIC(6,4),
        down_ask             NUMERIC(6,4),
        created_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
    CREATE INDEX IF NOT EXISTS predictions_slim_tick_start_idx
        ON predictions_slim (tick_start_ms DESC);
    CREATE INDEX IF NOT EXISTS predictions_slim_market_slug_idx
        ON predictions_slim (market_slug);
"""


def ensure_table():
    with _get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(CREATE_TABLE_SQL)
            cur.execute(CREATE_MARKET_OUTCOMES_SQL)
            cur.execute(CREATE_PREDICTION_FEATURES_SQL)
            cur.execute(CREATE_TICK_LOG_SQL)
            cur.execute(CREATE_PREDICTIONS_SLIM_SQL)
        conn.commit()


def record_market_outcome(
        market_slug: str,
        market_start_ms: int,
        outcome: int,
        final_up_price: float = None,
        final_down_price: float = None,
) -> None:
    with _get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO market_outcomes
                (market_slug, market_start_ms, outcome, final_up_price, final_down_price)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (market_slug)
                DO UPDATE SET
                    outcome          = EXCLUDED.outcome,
                    final_up_price   = EXCLUDED.final_up_price,
                    final_down_price = EXCLUDED.final_down_price,
                    recorded_at      = NOW()
            """, (market_slug, market_start_ms, outcome, final_up_price, final_down_price))
        conn.commit()


def _py(val):
    if val is None:
        return None
    if isinstance(val, (np.integer,)):
        return int(val)
    if isinstance(val, (np.floating,)):
        return float(val)
    if isinstance(val, (np.bool_,)):
        return bool(val)
    return val


def save_prediction(market_slug: str, result: dict, t_signal_ms: int | None = None) -> int | None:
    r = {k: _py(v) for k, v in result.items() if k != '_feature_vec'}
    with _get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO predictions (
                    market_slug, prob_up, rows_predicted,
                    up_bid, up_ask, down_bid, down_ask,
                    should_trade, trade_dir, trade_price,
                    kelly_fraction, free_capital, distributed,
                    total_bankroll, target_dollars, buy_amount,
                    execution_status, t_signal_ms
                ) VALUES (
                    %s, %s, %s,
                    %s, %s, %s, %s,
                    %s, %s, %s,
                    %s, %s, %s,
                    %s, %s, %s,
                    %s, %s
                )
                RETURNING id
            """, (
                market_slug,
                r['prob_up'],
                r.get('rows_predicted', 0),
                r['up_bid'],   r['up_ask'],
                r['down_bid'], r['down_ask'],
                r['should_trade'],
                r.get('trade_dir'),
                r.get('trade_price'),
                r.get('kelly_fraction'),
                r.get('free_capital'),
                r.get('distributed'),
                r.get('total_bankroll'),
                r.get('target_dollars'),
                r.get('buy_amount', 0),
                'queued' if r.get('should_trade') else 'skipped',
                t_signal_ms,
            ))
            row = cur.fetchone()
        conn.commit()
    return row[0] if row else None


def save_prediction_features(prediction_id: int, feature_vec: dict) -> None:
    if not feature_vec:
        return
    import json as _json
    import math as _math
    _safe = {k: (None if isinstance(v, float) and not _math.isfinite(v) else v)
             for k, v in feature_vec.items()}
    with _get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO prediction_features (prediction_id, features_json)
                VALUES (%s, %s)
                ON CONFLICT (prediction_id) DO NOTHING
            """, (prediction_id, _json.dumps(_safe)))
        conn.commit()


# ---------------------------------------------------------------------------
# Инкрементальные фетчеры (только новые строки)
# ---------------------------------------------------------------------------

def _fetch_active_market() -> tuple | None:
    """Возвращает (market_slug, market_start_ms) активного маркета или None."""
    query = """
        SELECT market_slug, market_start_ms, MAX(ts_ms) AS max_ts
        FROM orderbook_snapshots
        GROUP BY market_slug, market_start_ms
        ORDER BY market_start_ms DESC
        LIMIT 1
    """
    result = pd.read_sql(query, _engine)
    if result.empty:
        return None
    row = result.iloc[0]
    if row['max_ts'] - row['market_start_ms'] >= 16 * 60 * 1000:
        return None
    return str(row['market_slug']), int(row['market_start_ms'])


def _fetch_all_ob(market_slug: str) -> pd.DataFrame:
    """Полный фетч ордербука маркета (вызывается только при смене маркета)."""
    return pd.read_sql(
        "SELECT * FROM orderbook_snapshots WHERE market_slug = %s ORDER BY ts_ms",
        _engine, params=(market_slug,),
    )


def _fetch_new_ob(market_slug: str, after_ts_ms: int) -> pd.DataFrame:
    """Строки с ts_ms >= after_ts_ms - 1000 (перезаписываем последние 2 секунды)."""
    return pd.read_sql(
        "SELECT * FROM orderbook_snapshots WHERE market_slug = %s AND ts_ms >= %s ORDER BY ts_ms",
        _engine, params=(market_slug, after_ts_ms - 1000),
    )


def _fetch_initial_btc_raw() -> pd.DataFrame:
    """Первый фетч BTC: последние 3 часа в raw формате."""
    with _engine.connect() as conn:
        row = conn.execute(
            text("SELECT MAX(open_time) FROM binance_kline")
        ).fetchone()
    max_open_time = int(row[0]) if row and row[0] is not None else 0
    threshold = max_open_time - 3 * 60 * 60 * 1000 - 60 * 1000
    return pd.read_sql(
        """
        SELECT id, open_time, open_price, high_price, low_price,
               close_price, volume, quote_volume, trades,
               taker_buy_base, taker_buy_quote, saved_at_ms
        FROM binance_kline
        WHERE open_time >= %s
        ORDER BY open_time
        """,
        _engine,
        params=(threshold,),
    )


def _fetch_new_btc_raw(after_open_time: int) -> pd.DataFrame:
    """Только свечи с open_time > after_open_time."""
    return pd.read_sql(
        """
        SELECT id, open_time, open_price, high_price, low_price,
               close_price, volume, quote_volume, trades,
               taker_buy_base, taker_buy_quote, saved_at_ms
        FROM binance_kline
        WHERE open_time > %s
        ORDER BY open_time
        """,
        _engine, params=(after_open_time,),
    )


def _extend_ob_derived(poly_df: pd.DataFrame, market_start_ms: int) -> None:
    """Инкрементально вычисляет производные OB-колонки для новых строк.

    Добавляет только строки с ts_ms > последней строки _live_poly_derived,
    обновляет скалярное состояние (first_mid, open_imb, imb_pos счётчики).
    """
    global _live_poly_derived, _live_ob_first_mid_down, _live_ob_open_imb_down
    global _live_ob_open_imb_up, _live_ob_open_total_depth_up
    global _live_imb_pos_up, _live_imb_total_up

    if _live_poly_derived is not None and not _live_poly_derived.empty:
        last_ts  = int(_live_poly_derived['ts_ms'].max())
        new_raw  = poly_df[poly_df['ts_ms'] > last_ts].copy()
    else:
        new_raw  = poly_df.copy()

    if new_raw.empty:
        return

    new_raw['market_start_ms'] = market_start_ms
    new_raw['elapsed_min']     = (new_raw['ts_ms'] - market_start_ms) / 60_000
    new_raw['timestamp']       = pd.to_datetime(new_raw['ts_ms'], unit='ms')

    # H2: target_second_ms — если колонка отсутствует в БД, вычисляем локально.
    # В training-данных это "запланированная" секунда снапшота (round down ts_ms
    # до ближайшей секунды). Live-приближение: (ts_ms // 1000) * 1000.
    # Это даст в худшем случае lateness=0 (а не реальную задержку),
    # но феча target_second_ms доступна для модели, и распределение значений
    # совпадает с тем, что было в training (целые секунды).
    if _HAS_TARGET_SECOND_MS is False or 'target_second_ms' not in new_raw.columns:
        new_raw['target_second_ms'] = (new_raw['ts_ms'] // 1000) * 1000

    new_raw = _calculate_ob_features(new_raw)

    if _live_poly_derived is None or _live_poly_derived.empty:
        _live_poly_derived = new_raw.reset_index(drop=True)
    else:
        _live_poly_derived = pd.concat([_live_poly_derived, new_raw], ignore_index=True)

    # Инкрементальная динамика (внутренний кэш _ob_dynamics_cache)
    _live_poly_derived = _add_ob_window_dynamics(_live_poly_derived)
    # Rolling 30s: max ~900 строк за 15 мин, пересчёт быстрый
    _live_poly_derived = _add_ob_time_features(_live_poly_derived)

    # Обновляем per-market скаляры (берём из первой строки _live_poly_derived)
    first = _live_poly_derived.iloc[0]
    if np.isnan(_live_ob_first_mid_down):
        v = float(first.get('mid_price_down', np.nan))
        if not np.isnan(v) and v > 0:
            _live_ob_first_mid_down = v
    if np.isnan(_live_ob_open_imb_down):
        v = float(first.get('imbalance_basic_depth_1_down', np.nan))
        if not np.isnan(v):
            _live_ob_open_imb_down = v
    if np.isnan(_live_ob_open_imb_up):
        v = float(first.get('imbalance_basic_depth_1_up', np.nan))
        if not np.isnan(v):
            _live_ob_open_imb_up = v
    if np.isnan(_live_ob_open_total_depth_up):
        v = float(first.get('total_depth_up', np.nan))
        if not np.isnan(v) and v > 0:
            _live_ob_open_total_depth_up = v

    imb_up = new_raw['imbalance_basic_depth_1_up']
    _live_imb_pos_up   += int((imb_up > 0).where(imb_up.notna(), False).sum())
    _live_imb_total_up += int(imb_up.notna().sum())


def _prepare_last_ob_row(market_start_ms: int) -> dict:
    """Возвращает dict всех OB-фичей для последней строки _live_poly_derived.

    Включает raw-колонки (asks/bids цены и объёмы), производные (mid_slope_down,
    mid_rv_30s, ask_top_share_down) и per-market скаляры (open_imbalance_down,
    drift_x_time_down, imb_pos_frac_up).
    """
    df = _live_poly_derived
    if df is None or df.empty:
        raise ValueError("OB derived cache is empty")

    last  = df.iloc[-1]
    ts_ms = int(last['ts_ms'])
    te    = min(max((ts_ms - market_start_ms) / (15 * 60_000), 0.0), 1.0)

    row = {col: last[col] for col in df.columns}

    row['open_imbalance_down']   = _live_ob_open_imb_down
    row['open_imbalance_up']     = _live_ob_open_imb_up
    row['open_total_depth_up']   = _live_ob_open_total_depth_up

    mid_last = float(last.get('mid_price_down', np.nan))
    if not np.isnan(_live_ob_first_mid_down) and _live_ob_first_mid_down > 0 and not np.isnan(mid_last):
        row['drift_x_time_down'] = (mid_last / _live_ob_first_mid_down - 1) * te
    else:
        row['drift_x_time_down'] = np.nan

    row['imb_pos_frac_up'] = (
        float(_live_imb_pos_up) / _live_imb_total_up if _live_imb_total_up > 0 else np.nan
    )

    return row


def _update_ob_cache() -> tuple[pd.DataFrame, str, int]:
    """Phase 1 (T+50ms): обновляет OB-кэш и производные OB-фичи.

    Возвращает (poly_df, market_slug, market_start_ms).
    Бросает ValueError если нет активного маркета или OB-данных.
    """
    global _live_market_slug, _live_market_start_ms
    global _live_poly_df, _live_ob_last_ts
    global _live_poly_derived
    global _live_ob_first_mid_down, _live_ob_open_imb_down
    global _live_ob_open_imb_up, _live_ob_open_total_depth_up
    global _live_imb_pos_up, _live_imb_total_up
    global _live_btc_trend300_at_start, _live_btc_rsi14_at_start, _live_btc_rvol60_at_start
    global _live_btc_close_at_start

    # ── 1. Текущий маркет ────────────────────────────────────────────────────
    market_info = _fetch_active_market()
    if market_info is None:
        raise ValueError("No active market in DB")
    market_slug, market_start_ms = market_info

    # ── 2. Ордербук ──────────────────────────────────────────────────────────
    if market_slug != _live_market_slug:
        log.info("[CACHE] new market %s — full OB fetch", market_slug)
        _live_poly_df         = _fetch_all_ob(market_slug)
        _live_market_slug     = market_slug
        _live_market_start_ms = market_start_ms
        _live_ob_last_ts      = int(_live_poly_df['ts_ms'].max()) if not _live_poly_df.empty else 0
        # Сбрасываем per-market состояние
        _live_poly_derived           = None
        _live_ob_first_mid_down      = float('nan')
        _live_ob_open_imb_down       = float('nan')
        _live_ob_open_imb_up         = float('nan')
        _live_ob_open_total_depth_up = float('nan')
        _live_imb_pos_up             = 0
        _live_imb_total_up           = 0
        _live_btc_trend300_at_start  = float('nan')
        _live_btc_rsi14_at_start     = float('nan')
        _live_btc_rvol60_at_start    = float('nan')
        _live_btc_close_at_start     = float('nan')
        # M1: чистим OLS-кэш всех завершившихся маркетов кроме текущего.
        # Без чистки за сутки накапливается ~96 entries (~700KB), долгосрочно течёт.
        _stale_keys = [k for k in _ob_dynamics_cache if k != market_start_ms]
        for k in _stale_keys:
            del _ob_dynamics_cache[k]
    else:
        if _live_ob_last_ts is not None:  # всегда не None (0 как sentinel для пустого старта)
            fresh = _fetch_new_ob(market_slug, _live_ob_last_ts)
            if not fresh.empty:
                # Upsert: перезаписываем строки с совпадающими ts_ms (T и T-1),
                # добавляем действительно новые. Вся история за пределами окна остаётся.
                _live_poly_df = _live_poly_df[~_live_poly_df['ts_ms'].isin(fresh['ts_ms'])]
                _live_poly_df = pd.concat([_live_poly_df, fresh], ignore_index=True)
                _live_poly_df = _live_poly_df.sort_values('ts_ms').reset_index(drop=True)
                _live_ob_last_ts = int(_live_poly_df['ts_ms'].max())

    if _live_poly_df is None or _live_poly_df.empty:
        raise ValueError("OB cache is empty")

    # ── 3. Производные OB-колонки (инкрементально) ───────────────────────────
    _extend_ob_derived(_live_poly_df, market_start_ms)

    return _live_poly_df, market_slug, market_start_ms


def _refresh_btc_raw_cache() -> None:
    """Только обновление _live_btc_raw из БД (без проверок и parse).

    Используется как в Phase 2 (_update_btc_cache), так и на skip-пути
    "OB unchanged" — чтобы прогреть кэш для следующего тика.
    """
    global _live_btc_raw, _live_btc_last_open_time

    if _live_btc_raw is None:
        log.info("[CACHE] initial BTC raw fetch")
        _live_btc_raw = _fetch_initial_btc_raw()
        _live_btc_last_open_time = (
            int(_live_btc_raw['open_time'].max()) if not _live_btc_raw.empty else None
        )
    elif _live_btc_last_open_time is not None:
        new_candles = _fetch_new_btc_raw(_live_btc_last_open_time)
        if not new_candles.empty:
            _live_btc_raw = pd.concat([_live_btc_raw, new_candles], ignore_index=True)
            if len(_live_btc_raw) > _BTC_KEEP_ROWS:
                _live_btc_raw = _live_btc_raw.iloc[-_BTC_KEEP_ROWS:].reset_index(drop=True)
            _live_btc_last_open_time = int(_live_btc_raw['open_time'].max())


def _update_btc_cache(tick_start_ms: int) -> pd.DataFrame:
    """Phase 2 (T+200ms): обновляет BTC-кэш, проверяет наличие нужной свечи T-1.

    Бросает ValueError если свеча T-1 ещё не сохранена в БД.
    Зависит от _live_market_start_ms, установленного в _update_ob_cache().
    """
    global _live_btc_trend300_at_start, _live_btc_rsi14_at_start, _live_btc_rvol60_at_start
    global _live_btc_close_at_start

    # ── 1. Фетч свечей ───────────────────────────────────────────────────────
    _refresh_btc_raw_cache()

    if _live_btc_raw is None or _live_btc_raw.empty:
        raise ValueError("BTC candle cache is empty")

    # ── 2. Проверка наличия свечи T-1 ────────────────────────────────────────
    needed_open_time = (tick_start_ms // 1000 - 1) * 1000
    if needed_open_time not in _live_btc_raw['open_time'].values:
        raise ValueError(
            f"BTC candle open_time={needed_open_time} not yet in binance_kline — retry next tick"
        )

    btc_df = parse_candles_from_db(_live_btc_raw)

    # ── 3. BTC фичи на старте маркета (вычисляются один раз) ─────────────────
    if np.isnan(_live_btc_trend300_at_start) and _live_market_start_ms is not None:
        _mkt_ts = pd.to_datetime(_live_market_start_ms, unit='ms')
        _before = btc_df[btc_df['timestamp'] <= _mkt_ts]
        if not _before.empty:
            n_before = len(_before)
            ema_tail = _before['close'].iloc[-min(2000, n_before):]
            ema_300  = float(ema_tail.ewm(span=300, adjust=False).mean().iloc[-1])
            c0       = float(_before['close'].iloc[-1])
            _live_btc_trend300_at_start = float((c0 - ema_300) / ema_300) if ema_300 > 0 else np.nan
            _live_btc_close_at_start    = c0

            c_slice_60 = _before['close'].iloc[-min(62, n_before):]
            with np.errstate(divide='ignore', invalid='ignore'):
                lr_60 = np.where(
                    (c_slice_60.values[:-1] > 0) & (c_slice_60.values[1:] > 0),
                    np.log(c_slice_60.values[1:] / c_slice_60.values[:-1]),
                    np.nan,
                )
            _live_btc_rvol60_at_start = float(np.nanstd(lr_60[-60:], ddof=1)) if len(lr_60) >= 2 else np.nan

            rsi_slice = _before['close'].iloc[-min(200, n_before):]
            _live_btc_rsi14_at_start = _rsi_scalar(rsi_slice, 14)

    return btc_df


def _update_live_caches(tick_start_ms: int | None = None) -> tuple[pd.DataFrame, pd.DataFrame, str, int]:
    """Обёртка для обратной совместимости: вызывает обе фазы последовательно."""
    poly_df, market_slug, market_start_ms = _update_ob_cache()
    btc_df = _update_btc_cache(tick_start_ms if tick_start_ms is not None else int(time.time() * 1000))
    return poly_df, btc_df, market_slug, market_start_ms


# ---------------------------------------------------------------------------
# Live prediction from DB
# ---------------------------------------------------------------------------

def _btc_save_latency(btc_open_time: int | None) -> tuple[int | None, int | None]:
    """Возвращает (saved_at_ms, save_latency_ms) для свечи с данным open_time."""
    if btc_open_time is None or _live_btc_raw is None or _live_btc_raw.empty:
        return None, None
    row = _live_btc_raw[_live_btc_raw['open_time'] == btc_open_time]
    if row.empty or 'saved_at_ms' not in row.columns:
        return None, None
    saved = int(row['saved_at_ms'].iloc[0])
    latency = saved - (btc_open_time + 999)
    return saved, latency


def save_prediction_slim(slug: str, market_start_ms: int, result: dict,
                         tick_start_ms: int, cache_fetch_ms: int,
                         feature_ms: int, model_ms: int,
                         ob_rows: int) -> None:
    btc_open_time = result.get('btc_open_time')
    ob_ts_ms      = result.get('ob_ts_ms')
    now_ms        = int(time.time() * 1000)
    total_tick_ms = now_ms - tick_start_ms

    btc_saved_at, btc_save_latency = _btc_save_latency(btc_open_time)
    btc_candle_age = (tick_start_ms - (btc_open_time + 999)) if btc_open_time is not None else None
    ob_age         = (tick_start_ms - ob_ts_ms) if ob_ts_ms is not None else None

    sql = """
        INSERT INTO predictions_slim (
            market_slug, market_start_ms,
            tick_start_ms, ms_into_second, total_tick_ms,
            btc_open_time, btc_candle_age_ms, btc_save_latency_ms, btc_saved_at_ms,
            ob_ts_ms, ob_age_ms, ob_rows,
            cache_fetch_ms, feature_ms, model_ms,
            prob_up, staleness_ms,
            should_trade, trade_dir, buy_amount,
            up_bid, up_ask, down_bid, down_ask
        ) VALUES (
            %s, %s, %s, %s, %s,
            %s, %s, %s, %s,
            %s, %s, %s,
            %s, %s, %s,
            %s, %s,
            %s, %s, %s,
            %s, %s, %s, %s
        )
    """
    vals = (
        slug, market_start_ms,
        tick_start_ms, result.get('ms_into_second'), total_tick_ms,
        btc_open_time, btc_candle_age, btc_save_latency, btc_saved_at,
        ob_ts_ms, ob_age, ob_rows,
        cache_fetch_ms, feature_ms, model_ms,
        result.get('prob_up') if not (result.get('prob_up') != result.get('prob_up')) else None,
        result.get('staleness_ms'),
        result.get('should_trade', False), result.get('trade_dir'), result.get('buy_amount', 0.0),
        result.get('up_bid'), result.get('up_ask'),
        result.get('down_bid'), result.get('down_ask'),
    )
    try:
        with _get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, vals)
            conn.commit()
    except Exception as e:
        log.warning("[WARN] predictions_slim save error: %s", e)


def save_tick_log(
        market_slug: str,
        market_start_ms: int,
        result: dict,
        timing: dict,
        prediction_id: int | None,
) -> None:
    """Одна строка в tick_log на каждый тик предиктора."""
    try:
        with _get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO tick_log (
                        t_tick_start, t_ob_fetched, t_features_done, t_model_done, t_saved,
                        dur_cache_fetch_ms, dur_features_ms, dur_model_ms, dur_save_ms, dur_total_ms,
                        market_slug, market_start_ms, elapsed_min,
                        ob_ts_ms, ob_age_ms, ob_lateness_ms, ob_rows, ms_into_second,
                        btc_open_time, btc_candle_age_ms, btc_save_latency_ms, staleness_ms,
                        prob_up, edge_up, edge_down,
                        should_trade, trade_dir, trade_price, buy_amount,
                        skip_reason, prediction_id
                    ) VALUES (
                        %s,%s,%s,%s,%s,
                        %s,%s,%s,%s,%s,
                        %s,%s,%s,
                        %s,%s,%s,%s,%s,
                        %s,%s,%s,%s,
                        %s,%s,%s,
                        %s,%s,%s,%s,
                        %s,%s
                    )
                """, (
                    timing.get('t_tick_start'),
                    timing.get('t_ob_fetched'),
                    timing.get('t_features_done'),
                    timing.get('t_model_done'),
                    timing.get('t_saved'),
                    timing.get('dur_cache_fetch_ms'),
                    timing.get('dur_features_ms'),
                    timing.get('dur_model_ms'),
                    timing.get('dur_save_ms'),
                    timing.get('dur_total_ms'),
                    market_slug,
                    market_start_ms,
                    timing.get('elapsed_min'),
                    result.get('ob_ts_ms'),
                    timing.get('ob_age_ms'),
                    timing.get('ob_lateness_ms'),
                    timing.get('ob_rows'),
                    result.get('ms_into_second'),
                    result.get('btc_open_time'),
                    timing.get('btc_candle_age_ms'),
                    timing.get('btc_save_latency_ms'),
                    result.get('staleness_ms'),
                    _py(result.get('prob_up')),
                    _py(result.get('edge_up')),
                    _py(result.get('edge_down')),
                    result.get('should_trade', False),
                    result.get('trade_dir'),
                    _py(result.get('trade_price')),
                    _py(result.get('buy_amount', 0.0)),
                    result.get('skip_reason'),
                    prediction_id,
                ))
            conn.commit()
    except Exception as e:
        log.warning("[WARN] tick_log save error: %s", e)


def predict_live() -> dict:
    global _last_ob_ts_ms

    # ── Phase 1: T+50ms — OB, баланс, OB-фичи ───────────────────────────────
    # Вызывается сразу после пробуждения по T+50ms (main loop уже поспал).
    _phase1_start_ms = int(time.time() * 1000)
    _tick_second     = _phase1_start_ms // 1000

    poly_df, slug, market_start_ms = _update_ob_cache()

    current_max_ts = int(poly_df['ts_ms'].max())
    if current_max_ts == _last_ob_ts_ms:
        # Прогреваем BTC-кэш даже на skip — Phase 2 следующего тика фетчит меньше.
        try:
            _refresh_btc_raw_cache()
        except Exception as _e:
            log.warning("[WARN] BTC cache refresh on skip failed: %s", _e)
        raise ValueError(f"OB snapshot unchanged (ts_ms={current_max_ts}), skipping")
    # _last_ob_ts_ms обновляем только после успеха Phase 2 — иначе BTC-ошибка
    # заблокирует следующий тик через "OB unchanged" при том же снапшоте.

    _ob_lateness_ms = None
    if 'lateness_ms' in poly_df.columns:
        _last_lat = poly_df.iloc[-1].get('lateness_ms')
        if _last_lat is not None and not (isinstance(_last_lat, float) and math.isnan(_last_lat)):
            _ob_lateness_ms = int(_last_lat)

    distributed, locked_direction = fetch_market_state(slug)
    capital       = fetch_free_capital()
    ob_row        = _prepare_last_ob_row(market_start_ms)

    # ── Sleep до T+200ms ─────────────────────────────────────────────────────
    _target_phase2 = _tick_second + 0.200
    _sleep_dur = _target_phase2 - time.time()
    if _sleep_dur > 0:
        time.sleep(_sleep_dur)

    # ── Phase 2: T+200ms — свечи + модель + сохранение ──────────────────────
    _tick_start_ms = int(time.time() * 1000)   # референс для staleness и BTC-проверки

    btc_df = _update_btc_cache(tick_start_ms=_tick_start_ms)  # raises ValueError если свечи нет
    _last_ob_ts_ms = current_max_ts  # фиксируем OB-указатель только после успеха BTC
    _t_ob_fetched = int(time.time() * 1000)
    cache_fetch_ms = _t_ob_fetched - _phase1_start_ms  # суммарное время обоих фаз фетча

    btc_scalars    = _compute_btc_last(btc_df)
    _btc_close_now = btc_scalars.get('close', np.nan)
    _dist_btc_open = (
        float(_btc_close_now / _live_btc_close_at_start - 1)
        if (not np.isnan(_live_btc_close_at_start) and _live_btc_close_at_start > 0
            and not np.isnan(_btc_close_now) and _btc_close_now > 0)
        else np.nan
    )
    feature_dict = {
        **ob_row, **btc_scalars,
        'btc_trend300_at_start': _live_btc_trend300_at_start,
        'btc_rsi14_at_start':    _live_btc_rsi14_at_start,
        'btc_rvol60_at_start':   _live_btc_rvol60_at_start,
        'dist_btc_market_open':  _dist_btc_open,
    }
    feature_row      = pd.DataFrame([feature_dict])
    _t_features_done = int(time.time() * 1000)
    feature_ms       = _t_features_done - _t_ob_fetched

    result = predict(
        poly_df, btc_df,
        market_start_ms=market_start_ms,
        capital=capital,
        distributed=distributed,
        locked_direction=locked_direction,
        tick_start_ms=_tick_start_ms,
        _precomputed_features=feature_row,
    )
    _t_model_done = int(time.time() * 1000)
    model_ms = _t_model_done - _t_features_done

    # C4: Сначала сохраняем prediction (стабильный INSERT с RETURNING id),
    # потом пытаемся залочить направление. Если lock упадёт — у нас всё равно
    # записан тик с trade_dir, и можно расследовать пост-фактум.
    pred_id = save_prediction(slug, result, t_signal_ms=_t_model_done)
    if pred_id and result.get('_feature_vec'):
        save_prediction_features(pred_id, result['_feature_vec'])

    if result['should_trade'] and locked_direction is None and result.get('trade_dir'):
        try:
            lock_direction(slug, result['trade_dir'])
            log.info("[LOCK] direction=%s market=%s pred_id=%s",
                     result['trade_dir'].upper(), slug, pred_id)
        except Exception as _lock_err:
            log.error(
                "[LOCK] failed for market=%s dir=%s pred_id=%s: %s "
                "(prediction saved — расследуйте через market_allocation)",
                slug, result['trade_dir'], pred_id, _lock_err,
            )
    _t_saved    = int(time.time() * 1000)
    save_ms     = _t_saved - _t_model_done

    _btc_open_time       = result.get('btc_open_time')
    _btc_candle_age      = ((_tick_start_ms - (_btc_open_time + 999)) if _btc_open_time else None)
    _btc_saved_at, _btc_save_latency_ms = _btc_save_latency(_btc_open_time)

    _elapsed_min = None
    if not poly_df.empty:
        _elapsed_min = round(float((current_max_ts - market_start_ms) / 60_000), 3)

    timing = {
        't_tick_start':        _phase1_start_ms,
        't_ob_fetched':        _t_ob_fetched,
        't_features_done':     _t_features_done,
        't_model_done':        _t_model_done,
        't_saved':             _t_saved,
        'dur_cache_fetch_ms':  cache_fetch_ms,
        'dur_features_ms':     feature_ms,
        'dur_model_ms':        model_ms,
        'dur_save_ms':         save_ms,
        'dur_total_ms':        _t_saved - _phase1_start_ms,
        'elapsed_min':         _elapsed_min,
        'ob_age_ms':           (_tick_start_ms - current_max_ts) if current_max_ts else None,
        'ob_lateness_ms':      _ob_lateness_ms,
        'ob_rows':             len(poly_df),
        'btc_candle_age_ms':   _btc_candle_age,
        'btc_save_latency_ms': _btc_save_latency_ms,
    }

    save_tick_log(slug, market_start_ms, result, timing, pred_id)

    save_prediction_slim(
        slug, market_start_ms, result,
        tick_start_ms=_phase1_start_ms,
        cache_fetch_ms=cache_fetch_ms,
        feature_ms=feature_ms,
        model_ms=model_ms,
        ob_rows=len(poly_df),
    )
    return result


# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------

if __name__ == '__main__':
    def _sleep_to_next_tick():
        # Phase 1 стартует на T+50ms. Свеча T-1 финализируется ~T+130ms,
        # поэтому Phase 2 (фетч свечей) стартует на T+200ms — уже внутри predict_live().
        now  = time.time()
        frac = now - math.floor(now)
        if frac < 0.050:
            target = math.floor(now) + 0.050
        else:
            target = math.floor(now) + 1.050
        dur = target - now
        if dur > 0:
            time.sleep(dur)

    # C5: single-instance guard через PostgreSQL advisory lock.
    # Если другой инстанс уже запущен — упадём здесь, до ensure_table.
    _acquire_single_instance_lock()

    ensure_table()
    # H2: определяем схему (target_second_ms) после ensure_table.
    _detect_schema()

    log.info("[START] prediction loop (slim) — Ctrl+C to stop")

    _sleep_to_next_tick()
    while True:
        try:
            result = predict_live()
            trade_str = ('YES ' + str(result.get('trade_dir'))) if result['should_trade'] else 'NO'
            log.info("[OK] prob_up=%.4f trade=%s buy=$%.2f",
                     result['prob_up'], trade_str, result.get('buy_amount', 0))
        except ValueError as e:
            log.info("[WAIT] %s", e)
        except Exception as e:
            log.error("[ERROR] %s", e, exc_info=True)

        _sleep_to_next_tick()
