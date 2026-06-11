"""
predict_live_actual_ob.py

Альтернативная версия predict_live.py: получает СВЕЖИЙ orderbook через HTTP-запрос
к orderbook-poller (у которого живая WS-подписка на Polymarket) и использует его
для edge calculation. prob_up остаётся от старых features (модель ловит медленный
сигнал), edge и Kelly считаются на свежих ask/liquidity.

Концепция:
  - HTTP-запрос запускается в отдельном threading.Thread параллельно с Phase 2
    (BTC fetch + features + model predict), забирается перед edge calc.
  - Fallback на DB snapshot если HTTP не ответил / market mismatch / not ready /
    age too old.
  - A/B логирование: даже когда торгуем на fresh OB, считаем edge на DB OB
    параллельно. Можно посчитать сколько сделок изменилось бы.

Использует отдельный advisory lock от predict_live.py — оба могут работать
одновременно для A/B (но рекомендуется один торгует, другой пишет с MIN_BET_USD=999999).
"""

import http.client
import json
import logging
import math
import os
import threading
import time
from queue import Empty, Queue

import numpy as np
import pandas as pd
import psycopg2

# Импортируем всё из оригинала: константы, helpers, фичи, БД, кэши, lock, etc.
# noinspection PyUnresolvedReferences
from predict_live import (  # noqa: F401
    # Logging
    log,
    # Константы
    MODEL_FEATURES,
    MAX_MARKET_FRACTION,
    KELLY_MULTIPLIER,
    FEE_FACTOR,
    MIN_EDGE,
    LEVEL2_MIN_EDGE,
    ENTRY_MIN_ELAPSED,
    ENTRY_MAX_ELAPSED,
    PRICE_MIN,
    PRICE_MAX,
    MUST_HAVE_FEATURES,
    MIN_BET_USD,
    DB_CONFIG,
    # Helpers
    _get_connection,
    _safe_liq,
    _detect_schema,
    # Pipeline
    _update_ob_cache,
    _update_btc_cache,
    _refresh_btc_raw_cache,
    _compute_btc_last,
    _prepare_last_ob_row,
    _btc_save_latency,
    _py,
    # DB ops
    fetch_market_state,
    fetch_free_capital,
    lock_direction,
    save_prediction,
    save_prediction_features,
    save_tick_log,
    ensure_table,
)
import predict_live as _pl_state  # для доступа к module-level state (_model, _calibrator, _live_*, _last_ob_ts_ms)


def _sleep_to_next_tick() -> None:
    """Phase 1 стартует на T+50ms (та же логика что в predict_live.py main loop)."""
    now  = time.time()
    frac = now - math.floor(now)
    if frac < 0.050:
        target = math.floor(now) + 0.050
    else:
        target = math.floor(now) + 1.050
    dur = target - now
    if dur > 0:
        time.sleep(dur)

# ── HTTP конфиг ─────────────────────────────────────────────────────────────
OB_HTTP_HOST       = os.getenv('ORDERBOOK_HTTP_HOST', '127.0.0.1')
OB_HTTP_PORT       = int(os.getenv('ORDERBOOK_HTTP_PORT', '5001'))
OB_HTTP_TIMEOUT_MS = int(os.getenv('OB_HTTP_TIMEOUT_MS', '30'))
OB_HTTP_MAX_WS_AGE_MS = int(os.getenv('OB_HTTP_MAX_WS_AGE_MS', '500'))

# ── Отдельный advisory lock id (ascii "predactb") ────────────────────────────
PREDICT_ACTUAL_OB_LOCK_ID = 0x70726564_61637462

_actual_ob_advisory_lock_conn: "psycopg2.extensions.connection | None" = None


def _acquire_actual_ob_lock() -> None:
    """Отдельный advisory lock от predict_live.py — оба могут работать вместе."""
    global _actual_ob_advisory_lock_conn
    _actual_ob_advisory_lock_conn = psycopg2.connect(**DB_CONFIG)
    _actual_ob_advisory_lock_conn.autocommit = True
    with _actual_ob_advisory_lock_conn.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_lock(%s)", (PREDICT_ACTUAL_OB_LOCK_ID,))
        got = cur.fetchone()[0]
    if not got:
        _actual_ob_advisory_lock_conn.close()
        _actual_ob_advisory_lock_conn = None
        raise RuntimeError(
            "Another predict_live_actual_ob.py instance is already running "
            f"(pg_advisory_lock id={PREDICT_ACTUAL_OB_LOCK_ID}). Exiting."
        )
    log.info("[INIT-ACTUAL-OB] Advisory lock acquired (single-instance guard)")


# ── Выделенная таблица predictions_actual_ob ────────────────────────────────
# Логическая структура:
#   1. Метаданные тика и маркета
#   2. Таймлайн (абсолютные epoch-ms, по порядку событий)
#   3. Длительности (computed между событиями таймлайна)
#   4. Свежесть данных
#   5. Цены (DB и fresh) и edge (DB и fresh) для A/B
#   6. Решение (paper mode: should_trade почти всегда false)

CREATE_PREDICTIONS_ACTUAL_OB_SQL = """
CREATE TABLE IF NOT EXISTS predictions_actual_ob (
    id                          BIGSERIAL PRIMARY KEY,

    -- 1. Метаданные тика
    market_slug                 TEXT NOT NULL,
    market_start_ms             BIGINT NOT NULL,
    ms_into_second              INTEGER,
    elapsed_min                 NUMERIC(6,3),

    -- 2. Таймлайн (epoch-ms по порядку)
    t_phase1_start_ms           BIGINT NOT NULL,   -- T+50ms: wake, начало Phase 1 (OB cache, market state, capital)
    t_phase2_start_ms           BIGINT NOT NULL,   -- T+200ms: пробуждение после sleep
    t_fresh_ob_fetch_start_ms   BIGINT,            -- старт HTTP-запроса к orderbook-poller (тот же момент что t_phase2_start, но фиксируем явно)
    t_fresh_ob_fetch_done_ms    BIGINT,            -- момент получения JSON ответа (или timeout)
    t_btc_fetched_ms            BIGINT NOT NULL,   -- завершён BTC fetch + parse
    t_features_done_ms          BIGINT NOT NULL,   -- собран feature_row
    t_model_done_ms             BIGINT NOT NULL,   -- predict_proba + Kelly + выбор цен/edge
    t_saved_ms                  BIGINT NOT NULL,   -- INSERT в predictions_actual_ob завершён

    -- 3. Длительности (ms)
    dur_phase1_plus_sleep_ms    INTEGER,           -- от t_phase1_start до t_phase2_start (Phase 1 work + sleep до T+200)
    dur_fresh_ob_http_ms        INTEGER,           -- от t_fresh_ob_fetch_start до t_fresh_ob_fetch_done (чистый HTTP round-trip)
    dur_btc_fetch_ms            INTEGER,           -- от t_phase2_start до t_btc_fetched
    dur_features_ms             INTEGER,           -- от t_btc_fetched до t_features_done
    dur_model_ms                INTEGER,           -- от t_features_done до t_model_done
    dur_save_ms                 INTEGER,           -- от t_model_done до t_saved
    dur_total_ms                INTEGER NOT NULL,  -- от t_phase1_start до t_saved (полный тик)

    -- 4. Свежесть данных
    ob_ts_ms                    BIGINT,            -- ts_ms последнего DB OB-снапшота (стейл)
    ob_age_ms                   INTEGER,           -- t_phase2_start - ob_ts_ms (на момент решения)
    btc_open_time               BIGINT,
    btc_candle_age_ms           INTEGER,
    btc_save_latency_ms         INTEGER,
    staleness_ms                INTEGER,
    fresh_ob_age_ms             INTEGER,           -- ws_age_ms из HTTP-ответа
    fresh_ob_server_ts_ms       BIGINT,            -- server_ts_ms из HTTP-ответа

    -- 5. Источник OB и цены
    ob_source                   TEXT NOT NULL,     -- 'http' | 'db' | 'skipped'
    ob_fallback_reason          TEXT,              -- 'timeout' | 'market_mismatch' | 'not_ready' | ...

    -- DB-цены (стейл snapshot)
    db_bid_up                   NUMERIC(6,4),
    db_ask_up                   NUMERIC(6,4),
    db_bid_down                 NUMERIC(6,4),
    db_ask_down                 NUMERIC(6,4),

    -- Fresh-цены (NULL если ob_source != 'http')
    fresh_bid_up                NUMERIC(6,4),
    fresh_ask_up                NUMERIC(6,4),
    fresh_bid_down              NUMERIC(6,4),
    fresh_ask_down              NUMERIC(6,4),

    -- 6. Outcome модели и edges (всегда оба для A/B)
    prob_up                     NUMERIC(8,6),
    edge_up_db                  NUMERIC(8,6),
    edge_down_db                NUMERIC(8,6),
    edge_up_fresh               NUMERIC(8,6),      -- NULL если ob_source != 'http'
    edge_down_fresh             NUMERIC(8,6),

    -- 7. Решение (в paper mode trade_dir может быть выставлен, но buy_amount=0)
    should_trade                BOOLEAN,
    trade_dir                   TEXT,
    trade_price                 NUMERIC(6,4),
    buy_amount                  NUMERIC(14,4),
    skip_reason                 TEXT,

    created_at                  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS predictions_actual_ob_t_phase1_idx
    ON predictions_actual_ob (t_phase1_start_ms DESC);
CREATE INDEX IF NOT EXISTS predictions_actual_ob_market_idx
    ON predictions_actual_ob (market_slug);
CREATE INDEX IF NOT EXISTS predictions_actual_ob_ob_source_idx
    ON predictions_actual_ob (ob_source);
"""


def ensure_actual_ob_table() -> None:
    with _get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(CREATE_PREDICTIONS_ACTUAL_OB_SQL)
        conn.commit()
    log.info("[INIT-ACTUAL-OB] predictions_actual_ob table ensured")


# ─────────────────────────────────────────────────────────────────────────────
# FreshObFetcher — параллельный HTTP-запрос к orderbook-poller
# ─────────────────────────────────────────────────────────────────────────────

class FreshObFetcher:
    """Запускает HTTP-запрос в фоновом потоке и забирает результат с timeout.

    Использует http.client с persistent connection (keep-alive). Connection
    переинициализируется при ошибке.
    """

    _shared_conn_lock = threading.Lock()
    _shared_conn: "http.client.HTTPConnection | None" = None

    @classmethod
    def _get_conn(cls) -> http.client.HTTPConnection:
        with cls._shared_conn_lock:
            if cls._shared_conn is None:
                cls._shared_conn = http.client.HTTPConnection(
                    OB_HTTP_HOST, OB_HTTP_PORT,
                    timeout=OB_HTTP_TIMEOUT_MS / 1000.0,
                )
            return cls._shared_conn

    @classmethod
    def _reset_conn(cls) -> None:
        with cls._shared_conn_lock:
            if cls._shared_conn is not None:
                try:
                    cls._shared_conn.close()
                except Exception:
                    pass
                cls._shared_conn = None

    def __init__(self) -> None:
        self._queue: "Queue[dict]" = Queue(maxsize=1)
        self._thread: "threading.Thread | None" = None
        self._market_slug: str | None = None
        self.fetch_start_ms: int | None = None   # выставляется в start()
        self.fetch_done_ms: int | None = None    # выставляется в _run() после получения ответа

    def start(self, market_slug: str) -> None:
        self._market_slug = market_slug
        self.fetch_start_ms = int(time.time() * 1000)
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def get(self, timeout_ms: int) -> dict:
        """Блокируется до результата или timeout. Возвращает dict с ok/error.

        Если timeout — fetch_done_ms останется None (поток ещё работает).
        """
        try:
            return self._queue.get(timeout=timeout_ms / 1000.0)
        except Empty:
            return {'ok': False, 'error': 'timeout'}

    def _run(self) -> None:
        result = self._fetch()
        self.fetch_done_ms = int(time.time() * 1000)
        try:
            self._queue.put_nowait(result)
        except Exception:
            # очередь полная — get() уже отдал timeout, не блокируем поток
            pass

    def _fetch(self) -> dict:
        slug = self._market_slug or ''
        path = f"/current-ob/{slug}"

        # Пробуем дважды — на случай stale connection после reconnect orderbook-poller
        for attempt in range(2):
            try:
                conn = self._get_conn()
                conn.request("GET", path)
                resp = conn.getresponse()
                body = resp.read()
                status = resp.status
                break
            except (http.client.HTTPException, OSError, ConnectionError) as e:
                self._reset_conn()
                if attempt == 1:
                    return {'ok': False, 'error': f'http_exc:{type(e).__name__}'}

        try:
            data = json.loads(body)
        except (json.JSONDecodeError, ValueError):
            return {'ok': False, 'error': f'json_decode_status_{status}'}

        if status == 409:
            return {'ok': False, 'error': data.get('error', 'mismatch_409')}
        if status == 503:
            return {'ok': False, 'error': data.get('error', 'unavailable_503')}
        if status != 200:
            return {'ok': False, 'error': f'http_{status}'}

        ws_age = data.get('ws_age_ms')
        if ws_age is None or ws_age > OB_HTTP_MAX_WS_AGE_MS:
            return {'ok': False, 'error': f'age_too_old:{ws_age}'}

        try:
            up_asks   = data['up']['asks']
            up_bids   = data['up']['bids']
            down_asks = data['down']['asks']
            down_bids = data['down']['bids']

            ask_up    = float(up_asks[0]['price'])   if len(up_asks)   >= 1 else 0.0
            ask_down  = float(down_asks[0]['price']) if len(down_asks) >= 1 else 0.0
            bid_up    = float(up_bids[0]['price'])   if len(up_bids)   >= 1 else 0.0
            bid_down  = float(down_bids[0]['price']) if len(down_bids) >= 1 else 0.0
            ask_up_1  = float(up_asks[1]['price'])   if len(up_asks)   >= 2 else float('nan')
            ask_down_1 = float(down_asks[1]['price']) if len(down_asks) >= 2 else float('nan')

            liq_up_0   = float(up_asks[0]['size'])   * ask_up   if len(up_asks)   >= 1 else 0.0
            liq_down_0 = float(down_asks[0]['size']) * ask_down if len(down_asks) >= 1 else 0.0
            liq_up_1   = (float(up_asks[1]['size'])   * ask_up_1)   if len(up_asks)   >= 2 and not math.isnan(ask_up_1)   else 0.0
            liq_down_1 = (float(down_asks[1]['size']) * ask_down_1) if len(down_asks) >= 2 and not math.isnan(ask_down_1) else 0.0
        except (KeyError, IndexError, ValueError, TypeError) as e:
            return {'ok': False, 'error': f'parse_exc:{type(e).__name__}'}

        # Защита: если top-level цены ноль (orderbook деградировал) — fallback
        if ask_up <= 0 or ask_down <= 0:
            return {'ok': False, 'error': 'zero_top_ask'}

        return {
            'ok': True,
            'error': None,
            'ask_up': ask_up,
            'ask_down': ask_down,
            'bid_up': bid_up,
            'bid_down': bid_down,
            'ask_up_1': ask_up_1,
            'ask_down_1': ask_down_1,
            'liq_up_0': liq_up_0,
            'liq_down_0': liq_down_0,
            'liq_up_1': liq_up_1,
            'liq_down_1': liq_down_1,
            'fresh_ob_age_ms': int(ws_age),
            'fresh_ob_server_ts_ms': int(data.get('server_ts_ms', 0)),
        }


# ─────────────────────────────────────────────────────────────────────────────
# Переопределённая predict() — принимает fresh_ob, считает edge на свежих ценах
# ─────────────────────────────────────────────────────────────────────────────

def _ce(ask: float) -> float:
    return ask * (1.0 + FEE_FACTOR * (ask * (1.0 - ask)) ** 2)


def predict(
    poly_df: pd.DataFrame,
    btc_df: pd.DataFrame,
    market_start_ms: int = None,
    capital: float = 0,
    distributed: float = 0,
    locked_direction: str = None,
    tick_start_ms: int = None,
    _precomputed_features: 'pd.DataFrame | None' = None,
    fresh_ob: dict | None = None,
) -> dict:
    """Аналог predict_live.predict() с поддержкой fresh_ob для edge calc."""
    _now_ms          = tick_start_ms if tick_start_ms is not None else int(time.time() * 1000)
    _ms_into_second  = _now_ms % 1000

    if 'ts_ms' in poly_df.columns:
        _ob_ts_ms = int(poly_df['ts_ms'].iloc[-1])
    elif 'Unnamed: 0' in poly_df.columns:
        _ob_ts_ms = int(poly_df['Unnamed: 0'].iloc[-1])
    else:
        _ob_ts_ms = None

    _btc_open_time: int | None = None
    if 'open_time' in btc_df.columns and not btc_df.empty:
        _matched = btc_df[btc_df['open_time'] <= _now_ms]
        if not _matched.empty:
            _btc_open_time   = int(_matched['open_time'].iloc[-1])
            _candle_close_ms = _btc_open_time + 999
        else:
            _btc_open_time   = int(btc_df['open_time'].iloc[-1])
            _candle_close_ms = _btc_open_time + 999
    elif 'timestamp' in btc_df.columns and not btc_df.empty:
        _candle_close_ms = int(pd.Timestamp(btc_df['timestamp'].iloc[-1]).timestamp() * 1000) + 999
    else:
        _candle_close_ms = None

    _TIMING_MAX    = 300
    _STALENESS_MAX = 250

    if _candle_close_ms is None:
        _staleness_ms = 0
        _stale        = True
    else:
        _staleness_ms = _now_ms - _candle_close_ms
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
            'fresh_ask_up':     None, 'fresh_ask_down': None,
            'fresh_ob_age_ms':  None, 'fresh_ob_server_ts_ms': None,
            'edge_up_fresh':    None, 'edge_down_fresh': None,
            'edge_up_db':       None, 'edge_down_db':   None,
            'ob_source':        'skipped',
            'ob_fallback_reason': None,
        }

    if _precomputed_features is not None:
        feature_row = _precomputed_features
    else:
        # Этого пути нет в production — _update_btc_cache в predict_live делает feature_row сам
        raise RuntimeError("predict_live_actual_ob.predict requires _precomputed_features")

    last = feature_row.iloc[0]

    # DB-значения (всегда вычисляем для A/B)
    ask_up_db    = float(last.get('asks_0_price_up',   float('nan')))
    ask_down_db  = float(last.get('asks_0_price_down', float('nan')))
    bid_up_db    = float(last.get('bids_0_price_up',   float('nan')))
    bid_down_db  = float(last.get('bids_0_price_down', float('nan')))
    ask_up_1_db  = float(last.get('asks_1_price_up',   float('nan')))
    ask_down_1_db = float(last.get('asks_1_price_down', float('nan')))
    liq_up_0_db   = _safe_liq(last.get('asks_0_amount_up'),   last.get('asks_0_price_up'))
    liq_down_0_db = _safe_liq(last.get('asks_0_amount_down'), last.get('asks_0_price_down'))
    liq_up_1_db   = _safe_liq(last.get('asks_1_amount_up'),   last.get('asks_1_price_up'))
    liq_down_1_db = _safe_liq(last.get('asks_1_amount_down'), last.get('asks_1_price_down'))

    # Выбор fresh vs db
    if fresh_ob is not None and fresh_ob.get('ok'):
        ask_up, ask_down = fresh_ob['ask_up'], fresh_ob['ask_down']
        bid_up, bid_down = fresh_ob['bid_up'], fresh_ob['bid_down']
        ask_up_1, ask_down_1 = fresh_ob['ask_up_1'], fresh_ob['ask_down_1']
        liq_up_0, liq_down_0 = fresh_ob['liq_up_0'], fresh_ob['liq_down_0']
        liq_up_1, liq_down_1 = fresh_ob['liq_up_1'], fresh_ob['liq_down_1']
        ob_source = 'http'
        ob_fallback_reason = None
        _fresh_ob_age_ms = fresh_ob['fresh_ob_age_ms']
        _fresh_ob_server_ts_ms = fresh_ob['fresh_ob_server_ts_ms']
    else:
        ask_up, ask_down = ask_up_db, ask_down_db
        bid_up, bid_down = bid_up_db, bid_down_db
        ask_up_1, ask_down_1 = ask_up_1_db, ask_down_1_db
        liq_up_0, liq_down_0 = liq_up_0_db, liq_down_0_db
        liq_up_1, liq_down_1 = liq_up_1_db, liq_down_1_db
        ob_source = 'db'
        ob_fallback_reason = fresh_ob.get('error') if fresh_ob else 'not_attempted'
        _fresh_ob_age_ms = None
        _fresh_ob_server_ts_ms = None
        if fresh_ob is not None:
            log.info("[FALLBACK] ob_http err=%s — using DB", ob_fallback_reason)

    if _pl_state._model is None:
        raise RuntimeError("Model not loaded")
    model    = _pl_state._model
    features = _pl_state._model_features

    missing = [c for c in features if c not in feature_row.columns]
    if missing:
        log.warning("[WARN] %d feature(s) missing, filling NaN: %s", len(missing), missing[:10])
        for _col in missing:
            feature_row[_col] = np.nan

    X       = feature_row[features]
    _X_dict = {col: float(X.iloc[0][col]) for col in X.columns}
    _nan_feats = X.columns[X.iloc[0].isna()].tolist()

    _must_nan = [c for c in _nan_feats if c in MUST_HAVE_FEATURES]
    if _must_nan:
        log.warning("[SKIP] must-have NaN feature(s): %s", _must_nan)
        return {
            'prob_up':        float('nan'),
            'rows_predicted': 0,
            'up_bid':         bid_up, 'up_ask': ask_up,
            'down_bid':       bid_down, 'down_ask': ask_down,
            'should_trade':   False,
            'trade_dir':      None,
            'trade_price':    None,
            'buy_amount':     0.0,
            'skip_reason':    f"must_have_nan({','.join(_must_nan)})",
            'staleness_ms':   _staleness_ms,
            'btc_open_time':  _btc_open_time,
            'ob_ts_ms':       _ob_ts_ms,
            'ms_into_second': _ms_into_second,
            'fresh_ask_up':   ask_up if ob_source == 'http' else None,
            'fresh_ask_down': ask_down if ob_source == 'http' else None,
            'fresh_ob_age_ms':       _fresh_ob_age_ms,
            'fresh_ob_server_ts_ms': _fresh_ob_server_ts_ms,
            'edge_up_fresh':  None, 'edge_down_fresh': None,
            'edge_up_db':     None, 'edge_down_db':   None,
            'ob_source':      ob_source,
            'ob_fallback_reason': ob_fallback_reason,
        }

    if _nan_feats and len(_nan_feats) > 3:
        _sample = ', '.join(_nan_feats[:5])
        log.warning("[SKIP] %d critical NaN features — skipping. Sample: %s", len(_nan_feats), _sample)
        return {
            'prob_up':        float('nan'),
            'rows_predicted': 0,
            'up_bid':         bid_up, 'up_ask': ask_up,
            'down_bid':       bid_down, 'down_ask': ask_down,
            'should_trade':   False,
            'trade_dir':      None,
            'trade_price':    None,
            'buy_amount':     0.0,
            'skip_reason':    f"too_many_nan({len(_nan_feats)})",
            'staleness_ms':   _staleness_ms,
            'btc_open_time':  _btc_open_time,
            'ob_ts_ms':       _ob_ts_ms,
            'ms_into_second': _ms_into_second,
            'fresh_ask_up':   ask_up if ob_source == 'http' else None,
            'fresh_ask_down': ask_down if ob_source == 'http' else None,
            'fresh_ob_age_ms':       _fresh_ob_age_ms,
            'fresh_ob_server_ts_ms': _fresh_ob_server_ts_ms,
            'edge_up_fresh':  None, 'edge_down_fresh': None,
            'edge_up_db':     None, 'edge_down_db':   None,
            'ob_source':      ob_source,
            'ob_fallback_reason': ob_fallback_reason,
        }

    if hasattr(model, 'predict_proba'):
        raw_prob = float(model.predict_proba(X)[0][1])
    else:
        raw_prob = float(model.predict(X)[0])
    if np.isnan(raw_prob):
        raw_prob = 0.5

    if _pl_state._calibrator is not None:
        cal = _pl_state._calibrator
        _logit_prob = float(np.log(np.clip(raw_prob, 1e-7, 1-1e-7) / (1 - np.clip(raw_prob, 1e-7, 1-1e-7))))
        if hasattr(cal, 'transform'):
            prob_up = float(cal.transform(np.array([raw_prob]))[0])
        elif hasattr(cal, 'predict_proba'):
            prob_up = float(cal.predict_proba(np.array([[_logit_prob]]))[0][1])
        elif hasattr(cal, 'predict'):
            prob_up = float(cal.predict(np.array([[_logit_prob]]))[0])
        else:
            raise TypeError(f"Unsupported calibrator: {type(cal).__name__}")
    else:
        prob_up = raw_prob
    if np.isnan(prob_up):
        prob_up = raw_prob if not np.isnan(raw_prob) else 0.5

    prob_down = 1.0 - prob_up

    # Edge на выбранных (fresh или db) ценах
    ce_up   = _ce(ask_up)   if not np.isnan(ask_up)   else float('nan')
    ce_down = _ce(ask_down) if not np.isnan(ask_down) else float('nan')
    raw_edge_up   = prob_up   - ce_up
    raw_edge_down = prob_down - ce_down

    # A/B: всегда считаем edge на db и на fresh (если был fresh)
    ce_up_db   = _ce(ask_up_db)   if not np.isnan(ask_up_db)   else float('nan')
    ce_down_db = _ce(ask_down_db) if not np.isnan(ask_down_db) else float('nan')
    edge_up_db   = prob_up   - ce_up_db
    edge_down_db = prob_down - ce_down_db

    if ob_source == 'http':
        edge_up_fresh = raw_edge_up
        edge_down_fresh = raw_edge_down
    else:
        edge_up_fresh = None
        edge_down_fresh = None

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
                    if bet_now > 0 and ask0 > 0 and ask1 > 0:
                        contracts   = (spent_0 / ask0) + (spent_1 / ask1)
                        _exec_price = bet_now / contracts if contracts > 0 else ask0
                    else:
                        _exec_price = ask0
                else:
                    bet_now     = spent_0
                    _exec_price = ask0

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
            "[KELLY] dir=%s edge=%.4f kelly_f=%.4f bet=$%.2f src=%s",
            _signal_dir.upper(), _signal_edge, kelly_f, bet_now, ob_source,
        )

    if bet_now == 0:
        should_trade = False

    bet_now_final = kelly_result.get('bet_now', 0.0)
    exec_price    = kelly_result.get('exec_price', _signal_price)

    log.info(
        "[PRED] P(up)=%.4f UP ask=%.4f bid=%.4f | DOWN ask=%.4f bid=%.4f | "
        "edge_up=%.4f edge_down=%.4f src=%s elapsed=%.2fmin",
        prob_up, ask_up, bid_up, ask_down, bid_down,
        raw_edge_up, raw_edge_down, ob_source, current_elapsed_min,
    )
    if should_trade:
        log.info("[TRADE] OPEN %s @ %.4f BUY $%.2f", str(_signal_dir).upper(), exec_price, bet_now_final)

    _skip_reason = None
    if not should_trade and _signal_dir is None:
        if not in_entry_window:
            _skip_reason = f"out_of_window({current_elapsed_min:.2f}min)"
        elif not up_price_ok and not down_price_ok:
            _skip_reason = "price_out_of_range"
        else:
            _skip_reason = f"no_edge(up={raw_edge_up:.4f},down={raw_edge_down:.4f})"

    def _f(x):
        return float(x) if x is not None and not (isinstance(x, float) and np.isnan(x)) else None

    return {
        'prob_up':          prob_up,
        'rows_predicted':   1,
        'up_bid':           float(bid_up),   'up_ask':   float(ask_up),
        'down_bid':         float(bid_down), 'down_ask': float(ask_down),
        'elapsed_min':      current_elapsed_min,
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
        # DB-цены (стейл snapshot) — всегда заполнены
        'db_bid_up':        _f(bid_up_db),  'db_ask_up':   _f(ask_up_db),
        'db_bid_down':      _f(bid_down_db), 'db_ask_down': _f(ask_down_db),
        # Fresh-цены — заполнены только если ob_source == 'http'
        'fresh_bid_up':     _f(bid_up)   if ob_source == 'http' else None,
        'fresh_ask_up':     _f(ask_up)   if ob_source == 'http' else None,
        'fresh_bid_down':   _f(bid_down) if ob_source == 'http' else None,
        'fresh_ask_down':   _f(ask_down) if ob_source == 'http' else None,
        'fresh_ob_age_ms':       _fresh_ob_age_ms,
        'fresh_ob_server_ts_ms': _fresh_ob_server_ts_ms,
        # Edges (A/B)
        'edge_up_fresh':    _f(edge_up_fresh),
        'edge_down_fresh':  _f(edge_down_fresh),
        'edge_up_db':       _f(edge_up_db),
        'edge_down_db':     _f(edge_down_db),
        'ob_source':        ob_source,
        'ob_fallback_reason': ob_fallback_reason,
        **kelly_result,
    }


# ─────────────────────────────────────────────────────────────────────────────
# save_prediction_actual_ob — пишет в выделенную таблицу с полным таймлайном
# ─────────────────────────────────────────────────────────────────────────────

def _safe_num(val):
    """Защита от NaN/inf при INSERT в NUMERIC колонки."""
    if val is None:
        return None
    if isinstance(val, float) and (math.isnan(val) or math.isinf(val)):
        return None
    return val


def save_prediction_actual_ob(
    slug: str,
    market_start_ms: int,
    result: dict,
    timing: dict,
) -> int:
    """Один INSERT в predictions_actual_ob.

    Caller передаёт timing БЕЗ t_saved_ms / dur_save_ms / dur_total_ms — функция
    выставляет их прямо перед INSERT (близко к "моменту отправки данных").

    Возвращает t_saved_ms — для логирования.
    """
    t_saved_ms = int(time.time() * 1000)
    timing['t_saved_ms']   = t_saved_ms
    timing['dur_save_ms']  = t_saved_ms - timing['t_model_done_ms']
    timing['dur_total_ms'] = t_saved_ms - timing['t_phase1_start_ms']
    sql_insert = """
        INSERT INTO predictions_actual_ob (
            market_slug, market_start_ms, ms_into_second, elapsed_min,
            t_phase1_start_ms, t_phase2_start_ms,
            t_fresh_ob_fetch_start_ms, t_fresh_ob_fetch_done_ms,
            t_btc_fetched_ms, t_features_done_ms, t_model_done_ms, t_saved_ms,
            dur_phase1_plus_sleep_ms, dur_fresh_ob_http_ms,
            dur_btc_fetch_ms, dur_features_ms, dur_model_ms, dur_save_ms, dur_total_ms,
            ob_ts_ms, ob_age_ms,
            btc_open_time, btc_candle_age_ms, btc_save_latency_ms, staleness_ms,
            fresh_ob_age_ms, fresh_ob_server_ts_ms,
            ob_source, ob_fallback_reason,
            db_bid_up, db_ask_up, db_bid_down, db_ask_down,
            fresh_bid_up, fresh_ask_up, fresh_bid_down, fresh_ask_down,
            prob_up, edge_up_db, edge_down_db, edge_up_fresh, edge_down_fresh,
            should_trade, trade_dir, trade_price, buy_amount, skip_reason
        ) VALUES (
            %s, %s, %s, %s,
            %s, %s,
            %s, %s,
            %s, %s, %s, %s,
            %s, %s,
            %s, %s, %s, %s, %s,
            %s, %s,
            %s, %s, %s, %s,
            %s, %s,
            %s, %s,
            %s, %s, %s, %s,
            %s, %s, %s, %s,
            %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s
        )
    """
    vals = (
        slug, market_start_ms, result.get('ms_into_second'), _safe_num(result.get('elapsed_min')),
        timing['t_phase1_start_ms'], timing['t_phase2_start_ms'],
        timing.get('t_fresh_ob_fetch_start_ms'), timing.get('t_fresh_ob_fetch_done_ms'),
        timing['t_btc_fetched_ms'], timing['t_features_done_ms'],
        timing['t_model_done_ms'], timing['t_saved_ms'],
        timing.get('dur_phase1_plus_sleep_ms'), timing.get('dur_fresh_ob_http_ms'),
        timing.get('dur_btc_fetch_ms'), timing.get('dur_features_ms'),
        timing.get('dur_model_ms'), timing.get('dur_save_ms'), timing.get('dur_total_ms'),
        result.get('ob_ts_ms'), timing.get('ob_age_ms'),
        result.get('btc_open_time'), timing.get('btc_candle_age_ms'),
        timing.get('btc_save_latency_ms'), result.get('staleness_ms'),
        result.get('fresh_ob_age_ms'), result.get('fresh_ob_server_ts_ms'),
        result.get('ob_source'), result.get('ob_fallback_reason'),
        _safe_num(result.get('db_bid_up')),  _safe_num(result.get('db_ask_up')),
        _safe_num(result.get('db_bid_down')), _safe_num(result.get('db_ask_down')),
        _safe_num(result.get('fresh_bid_up')),  _safe_num(result.get('fresh_ask_up')),
        _safe_num(result.get('fresh_bid_down')), _safe_num(result.get('fresh_ask_down')),
        _safe_num(result.get('prob_up')),
        _safe_num(result.get('edge_up_db')),  _safe_num(result.get('edge_down_db')),
        _safe_num(result.get('edge_up_fresh')), _safe_num(result.get('edge_down_fresh')),
        result.get('should_trade', False), result.get('trade_dir'),
        _safe_num(result.get('trade_price')), _safe_num(result.get('buy_amount', 0.0)),
        result.get('skip_reason'),
    )
    try:
        with _get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(sql_insert, vals)
            conn.commit()
    except Exception as e:
        log.warning("[WARN] predictions_actual_ob save error: %s", e)
    return t_saved_ms


# ─────────────────────────────────────────────────────────────────────────────
# Переопределённый predict_live() orchestrator
# ─────────────────────────────────────────────────────────────────────────────

def predict_live() -> dict:
    # ── Phase 1: T+50ms ─────────────────────────────────────────────────────
    t_phase1_start_ms = int(time.time() * 1000)
    _tick_second      = t_phase1_start_ms // 1000

    poly_df, slug, market_start_ms = _update_ob_cache()

    current_max_ts = int(poly_df['ts_ms'].max())
    if current_max_ts == _pl_state._last_ob_ts_ms:
        try:
            _refresh_btc_raw_cache()
        except Exception as _e:
            log.warning("[WARN] BTC cache refresh on skip failed: %s", _e)
        raise ValueError(f"OB snapshot unchanged (ts_ms={current_max_ts}), skipping")

    distributed, locked_direction = fetch_market_state(slug)
    capital       = fetch_free_capital()
    ob_row        = _prepare_last_ob_row(market_start_ms)

    # ── Sleep до T+200ms ────────────────────────────────────────────────────
    _target_phase2 = _tick_second + 0.200
    _sleep_dur = _target_phase2 - time.time()
    if _sleep_dur > 0:
        time.sleep(_sleep_dur)

    # ── Phase 2: T+200ms — fetcher стартует параллельно с BTC fetch ─────────
    t_phase2_start_ms = int(time.time() * 1000)

    fetcher = FreshObFetcher()
    fetcher.start(slug)
    # FreshObFetcher.start() сохраняет fetch_start_ms внутри (см. класс)

    btc_df = _update_btc_cache(tick_start_ms=t_phase2_start_ms)
    _pl_state._last_ob_ts_ms = current_max_ts
    t_btc_fetched_ms = int(time.time() * 1000)

    btc_scalars    = _compute_btc_last(btc_df)
    _btc_close_now = btc_scalars.get('close', np.nan)
    _dist_btc_open = (
        float(_btc_close_now / _pl_state._live_btc_close_at_start - 1)
        if (not np.isnan(_pl_state._live_btc_close_at_start) and _pl_state._live_btc_close_at_start > 0
            and not np.isnan(_btc_close_now) and _btc_close_now > 0)
        else np.nan
    )
    feature_dict = {
        **ob_row, **btc_scalars,
        'btc_trend300_at_start': _pl_state._live_btc_trend300_at_start,
        'btc_rsi14_at_start':    _pl_state._live_btc_rsi14_at_start,
        'btc_rvol60_at_start':   _pl_state._live_btc_rvol60_at_start,
        'dist_btc_market_open':  _dist_btc_open,
    }
    feature_row        = pd.DataFrame([feature_dict])
    t_features_done_ms = int(time.time() * 1000)

    # Забираем fresh_ob перед predict() — поток имел parallel time на ответ
    elapsed_since_phase2 = t_features_done_ms - t_phase2_start_ms
    remaining_timeout_ms = max(5, OB_HTTP_TIMEOUT_MS - elapsed_since_phase2)
    fresh_ob = fetcher.get(timeout_ms=remaining_timeout_ms)

    result = predict(
        poly_df, btc_df,
        market_start_ms=market_start_ms,
        capital=capital,
        distributed=distributed,
        locked_direction=locked_direction,
        tick_start_ms=t_phase2_start_ms,
        _precomputed_features=feature_row,
        fresh_ob=fresh_ob,
    )
    t_model_done_ms = int(time.time() * 1000)

    # Сохраняем в predictions (которую читает order-creator/paper-trader) и
    # фиксируем направление в market_allocation — это полная замена predict_live.py.
    # ВАЖНО: одновременно с этим процессом predict_live.py запускать НЕЛЬЗЯ —
    # будут дублироваться сигналы в predictions и race на lock_direction.
    pred_id = save_prediction(slug, result, t_signal_ms=t_model_done_ms)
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

    # Свежесть
    _btc_open_time       = result.get('btc_open_time')
    _btc_candle_age      = ((t_phase2_start_ms - (_btc_open_time + 999)) if _btc_open_time else None)
    _btc_saved_at, _btc_save_latency_ms = _btc_save_latency(_btc_open_time)
    _ob_age_ms           = (t_phase2_start_ms - current_max_ts) if current_max_ts else None

    # ── Один INSERT в predictions_actual_ob (не пишем в predictions / tick_log / predictions_slim)
    # t_saved_ms фиксируем после INSERT
    timing = {
        't_phase1_start_ms':         t_phase1_start_ms,
        't_phase2_start_ms':         t_phase2_start_ms,
        't_fresh_ob_fetch_start_ms': fetcher.fetch_start_ms,
        't_fresh_ob_fetch_done_ms':  fetcher.fetch_done_ms,
        't_btc_fetched_ms':          t_btc_fetched_ms,
        't_features_done_ms':        t_features_done_ms,
        't_model_done_ms':           t_model_done_ms,
        # t_saved_ms заполняется после INSERT — см. ниже
        'dur_phase1_plus_sleep_ms':  t_phase2_start_ms - t_phase1_start_ms,
        'dur_fresh_ob_http_ms':      (
            (fetcher.fetch_done_ms - fetcher.fetch_start_ms)
            if fetcher.fetch_done_ms is not None and fetcher.fetch_start_ms is not None
            else None
        ),
        'dur_btc_fetch_ms':          t_btc_fetched_ms - t_phase2_start_ms,
        'dur_features_ms':           t_features_done_ms - t_btc_fetched_ms,
        'dur_model_ms':              t_model_done_ms - t_features_done_ms,
        # dur_save_ms / dur_total_ms — после INSERT
        'ob_age_ms':                 _ob_age_ms,
        'btc_candle_age_ms':         _btc_candle_age,
        'btc_save_latency_ms':       _btc_save_latency_ms,
    }

    # save_prediction_actual_ob выставит t_saved_ms / dur_save_ms / dur_total_ms перед INSERT
    save_prediction_actual_ob(slug, market_start_ms, result, timing)

    log.debug(
        "[TIMING] phase1+sleep=%sms http=%sms btc=%sms feat=%sms model=%sms save=%sms total=%sms src=%s",
        timing['dur_phase1_plus_sleep_ms'], timing['dur_fresh_ob_http_ms'],
        timing['dur_btc_fetch_ms'], timing['dur_features_ms'],
        timing['dur_model_ms'], timing['dur_save_ms'], timing['dur_total_ms'],
        result.get('ob_source'),
    )
    return result


# ─────────────────────────────────────────────────────────────────────────────
# Main loop
# ─────────────────────────────────────────────────────────────────────────────

if __name__ == '__main__':
    _acquire_actual_ob_lock()

    # ensure_table() создаёт оригинальные таблицы predictions/tick_log/predictions_slim.
    # Нам нужны эти таблицы только косвенно — для _detect_schema, _update_btc_cache и т.п.
    # Вызываем — это идемпотентно (IF NOT EXISTS).
    ensure_table()
    ensure_actual_ob_table()
    _detect_schema()

    log.info("[START-ACTUAL-OB] prediction loop — Ctrl+C to stop")
    log.info("[CONFIG] OB_HTTP=http://%s:%d timeout=%dms max_ws_age=%dms",
             OB_HTTP_HOST, OB_HTTP_PORT, OB_HTTP_TIMEOUT_MS, OB_HTTP_MAX_WS_AGE_MS)

    _sleep_to_next_tick()
    while True:
        try:
            result = predict_live()
            trade_str = ('YES ' + str(result.get('trade_dir'))) if result['should_trade'] else 'NO'
            log.info("[OK] prob_up=%.4f trade=%s buy=$%.2f src=%s",
                     result['prob_up'], trade_str, result.get('buy_amount', 0),
                     result.get('ob_source', '?'))
        except ValueError as e:
            log.info("[WAIT] %s", e)
        except Exception as e:
            log.error("[ERROR] %s", e, exc_info=True)

        _sleep_to_next_tick()
