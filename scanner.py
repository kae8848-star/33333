"""
MACHINE SCANNER: Arbitrage Engine for USDT Perpetual Futures (Gate.io ↔ MEXC)
Author: Senior Quant Developer & HFT Engineer
Version: 8.0 (optimized for finding opportunities)
"""

import asyncio
import logging
import os
import time
from typing import List, Optional, Dict, Any

import streamlit as st
import pandas as pd
import ccxt.pro as ccxt_pro
from dotenv import load_dotenv

load_dotenv()

# ==================================================
# КОНФИГУРАЦИЯ (расширенная для поиска возможностей)
# ==================================================
BANKROLL_USD = 30.0
MAX_SLIPPAGE_PCT = 0.15 / 100          # было 0.08%, теперь 0.15%
MIN_GROSS_SPREAD = 0.1 / 100           # минимальный валовый спред для анализа (0.1%)
GATE_TAKER_FEE = 0.05 / 100
MEXC_TAKER_FEE = 0.04 / 100
TOTAL_FEE = GATE_TAKER_FEE + MEXC_TAKER_FEE
ALERT_PROFIT_THRESHOLD = 0.3 / 100
MAX_PAIRS_TO_SCAN = 150                # было 80
ORDER_BOOK_DEPTH = 7
MAX_CONCURRENT_REQUESTS = 15           # чуть больше конкурентности

PROXY_URL = None  # "http://127.0.0.1:7897"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logger = logging.getLogger("ArbitrageScanner")

def get_proxy_config():
    return {'proxies': {'http': PROXY_URL, 'https': PROXY_URL}} if PROXY_URL else {}

# ==================================================
# КЛИЕНТЫ БИРЖ
# ==================================================

class GateFuturesClient:
    def __init__(self, api_key: str, secret: str):
        config = {
            'apiKey': api_key,
            'secret': secret,
            'enableRateLimit': True,
            'options': {'defaultType': 'swap'},
        }
        config.update(get_proxy_config())
        self.exchange = ccxt_pro.gate(config)
        self.markets = None
        self.markets_by_base: Dict[str, Dict] = {}
        self.id_to_symbol: Dict[str, str] = {}

    async def load_markets(self):
        if self.markets is None:
            self.markets = await self.exchange.load_markets()
            for symbol, m in self.markets.items():
                if m.get('quote') == 'USDT' and m.get('linear') and m.get('type') in ('swap', 'future'):
                    base = m['base']
                    if base not in self.markets_by_base:
                        self.markets_by_base[base] = m
                    self.id_to_symbol[m['id']] = symbol
        return self.markets

    def get_market_id(self, base: str) -> Optional[str]:
        m = self.markets_by_base.get(base)
        return m['id'] if m else None

    async def fetch_tickers_by_ids(self, ids: List[str]) -> Dict[str, Dict]:
        if not ids:
            return {}
        return await self.exchange.fetch_tickers(ids)

    async def fetch_order_book(self, market_id: str, limit: int = ORDER_BOOK_DEPTH) -> Dict:
        return await self.exchange.fetch_order_book(market_id, limit)

    async def fetch_funding_rate(self, market_id: str) -> float:
        try:
            fr = await self.exchange.fetch_funding_rate(market_id)
            return fr.get('fundingRate', 0.0)
        except Exception:
            return 0.0

    def get_trading_url(self, base: str) -> str:
        return f"https://www.gate.io/futures/{base}_USDT"

    async def close(self):
        await self.exchange.close()


class MexcFuturesClient:
    def __init__(self, api_key: str, secret: str):
        config = {
            'apiKey': api_key,
            'secret': secret,
            'enableRateLimit': True,
            'options': {'defaultType': 'swap'},
        }
        config.update(get_proxy_config())
        self.exchange = ccxt_pro.mexc(config)
        self.markets = None
        self.markets_by_base: Dict[str, Dict] = {}
        self.id_to_symbol: Dict[str, str] = {}

    async def load_markets(self):
        if self.markets is None:
            self.markets = await self.exchange.load_markets()
            for symbol, m in self.markets.items():
                if m.get('quote') == 'USDT' and m.get('linear') and m.get('type') == 'swap':
                    base = m['base']
                    if base not in self.markets_by_base:
                        self.markets_by_base[base] = m
                    self.id_to_symbol[m['id']] = symbol
        return self.markets

    def get_market_id(self, base: str) -> Optional[str]:
        m = self.markets_by_base.get(base)
        return m['id'] if m else None

    async def fetch_tickers_by_ids(self, ids: List[str]) -> Dict[str, Dict]:
        if not ids:
            return {}
        return await self.exchange.fetch_tickers(ids)

    async def fetch_order_book(self, market_id: str, limit: int = ORDER_BOOK_DEPTH) -> Dict:
        return await self.exchange.fetch_order_book(market_id, limit)

    async def fetch_funding_rate(self, market_id: str) -> float:
        try:
            fr = await self.exchange.fetch_funding_rate(market_id)
            return fr.get('fundingRate', 0.0)
        except Exception:
            return 0.0

    def get_trading_url(self, base: str) -> str:
        return f"https://futures.mexc.com/exchange/{base}_USDT"

    async def close(self):
        await self.exchange.close()


# ==================================================
# СКАНЕР АРБИТРАЖА
# ==================================================

class ArbitrageScanner:
    def __init__(self, gate_key: str, gate_secret: str, mexc_key: str, mexc_secret: str):
        self.gate = GateFuturesClient(gate_key, gate_secret)
        self.mexc = MexcFuturesClient(mexc_key, mexc_secret)
        self.common_bases: List[str] = []
        self.pair_info: Dict[str, Dict] = {}
        self.semaphore = asyncio.Semaphore(MAX_CONCURRENT_REQUESTS)
        self.diagnostics = {}
        self.scan_stats = {
            'ticker_errors': 0,
            'ticker_success': 0,
            'orderbook_errors': 0,
            'first_errors': []
        }
        self.filter_stats = {
            'total_pairs': 0,
            'valid_tickers': 0,
            'gross_spread_positive': 0,
            'skipped_low_liquidity': 0,
            'skipped_slippage': 0,
            'net_profit_positive': 0,
        }
        self.gross_spread_samples = []
        self.all_net_profits = []  # для статистики макс. чистой прибыли
        logger.info("MACHINE SCANNER: Initialized. Bankroll: $30. Ready for Alpha.")

    async def discover_common_pairs(self) -> List[str]:
        logger.info("MACHINE SCANNER: Discovering common pairs...")
        self.diagnostics = {'errors': []}

        await self.gate.load_markets()
        await self.mexc.load_markets()

        gate_bases = set(self.gate.markets_by_base.keys())
        mexc_bases = set(self.mexc.markets_by_base.keys())

        common = gate_bases.intersection(mexc_bases)
        self.common_bases = sorted(common)[:MAX_PAIRS_TO_SCAN]

        self.pair_info = {}
        for base in self.common_bases:
            gate_id = self.gate.get_market_id(base)
            mexc_id = self.mexc.get_market_id(base)
            if gate_id and mexc_id:
                self.pair_info[base] = {'gate_id': gate_id, 'mexc_id': mexc_id}

        self.diagnostics.update({
            'gate_markets': len(gate_bases),
            'mexc_markets': len(mexc_bases),
            'intersection': len(common),
            'scanned_bases': len(self.pair_info),
            'sample_bases': self.common_bases[:10],
        })

        logger.info(f"MACHINE SCANNER: Found {len(self.pair_info)} common base assets.")
        return self.common_bases

    async def analyze_pair(self, base: str, info: Dict,
                           ticker_gate: Dict, ticker_mexc: Dict,
                           funding_gate: float, funding_mexc: float) -> Optional[Dict[str, Any]]:
        price_gate = ticker_gate['last']
        price_mexc = ticker_mexc['last']

        if price_gate > price_mexc:
            direction = "gate_short_mexc_long"
            gross_spread_pct = (price_gate - price_mexc) / price_mexc
        else:
            direction = "mexc_short_gate_long"
            gross_spread_pct = (price_mexc - price_gate) / price_gate

        # Сохраняем образцы
        if len(self.gross_spread_samples) < 5:
            self.gross_spread_samples.append({
                'base': base,
                'gate_price': price_gate,
                'mexc_price': price_mexc,
                'gross_spread_pct': gross_spread_pct,
                'direction': direction
            })

        # Пропускаем пары с слишком маленьким валовым спредом
        if gross_spread_pct < MIN_GROSS_SPREAD:
            return None

        try:
            async with self.semaphore:
                ob_gate = await self.gate.fetch_order_book(info['gate_id'])
                ob_mexc = await self.mexc.fetch_order_book(info['mexc_id'])
        except Exception as e:
            logger.debug(f"Order book error for {base}: {e}")
            self.scan_stats['orderbook_errors'] += 1
            return None

        if price_gate > price_mexc:
            gate_side = ob_gate['bids']
            mexc_side = ob_mexc['asks']
        else:
            gate_side = ob_gate['asks']
            mexc_side = ob_mexc['bids']

        slippage_gate = compute_slippage(gate_side, BANKROLL_USD)
        slippage_mexc = compute_slippage(mexc_side, BANKROLL_USD)

        if slippage_gate == float('inf') or slippage_mexc == float('inf'):
            self.filter_stats['skipped_low_liquidity'] += 1
            return None

        if slippage_gate > MAX_SLIPPAGE_PCT or slippage_mexc > MAX_SLIPPAGE_PCT:
            self.filter_stats['skipped_slippage'] += 1
            return None

        if gross_spread_pct > 0:
            self.filter_stats['gross_spread_positive'] += 1

        if direction == "gate_short_mexc_long":
            funding_impact = funding_mexc - funding_gate
        else:
            funding_impact = funding_gate - funding_mexc

        net_profit_pct = gross_spread_pct - TOTAL_FEE + funding_impact

        self.all_net_profits.append(net_profit_pct)

        if net_profit_pct > 0:
            self.filter_stats['net_profit_positive'] += 1

        return {
            "pair": f"{base}/USDT",
            "gate_price": price_gate,
            "mexc_price": price_mexc,
            "net_profit_pct": net_profit_pct,
            "gate_funding": funding_gate,
            "mexc_funding": funding_mexc,
            "direction": direction,
            "gate_url": self.gate.get_trading_url(base),
            "mexc_url": self.mexc.get_trading_url(base),
        }

    async def scan_all(self) -> List[Dict[str, Any]]:
        if not self.common_bases:
            await self.discover_common_pairs()

        if not self.pair_info:
            return []

        gate_ids = [info['gate_id'] for info in self.pair_info.values()]
        mexc_ids = [info['mexc_id'] for info in self.pair_info.values()]

        logger.info(f"Fetching tickers for {len(gate_ids)} Gate.io and {len(mexc_ids)} MEXC symbols...")

        self.scan_stats = {'ticker_errors': 0, 'ticker_success': 0, 'orderbook_errors': 0, 'first_errors': []}
        self.filter_stats = {k: 0 for k in self.filter_stats}
        self.filter_stats['total_pairs'] = len(self.pair_info)
        self.gross_spread_samples = []
        self.all_net_profits = []

        tickers_gate, tickers_mexc = await asyncio.gather(
            self.gate.fetch_tickers_by_ids(gate_ids),
            self.mexc.fetch_tickers_by_ids(mexc_ids),
            return_exceptions=True
        )

        if isinstance(tickers_gate, Exception):
            logger.error(f"Gate tickers failed: {tickers_gate}")
            self.scan_stats['ticker_errors'] += len(gate_ids)
            self.scan_stats['first_errors'].append(f"Gate tickers: {str(tickers_gate)[:200]}")
            tickers_gate = {}
        else:
            self.scan_stats['ticker_success'] += len(tickers_gate)
            self.diagnostics['gate_ticker_keys_sample'] = list(tickers_gate.keys())[:5]

        if isinstance(tickers_mexc, Exception):
            logger.error(f"MEXC tickers failed: {tickers_mexc}")
            self.scan_stats['ticker_errors'] += len(mexc_ids)
            self.scan_stats['first_errors'].append(f"MEXC tickers: {str(tickers_mexc)[:200]}")
            tickers_mexc = {}
        else:
            self.scan_stats['ticker_success'] += len(tickers_mexc)
            self.diagnostics['mexc_ticker_keys_sample'] = list(tickers_mexc.keys())[:5]

        funding_gate = {}
        funding_mexc = {}
        funding_tasks = []
        for base, info in self.pair_info.items():
            funding_tasks.append(self.gate.fetch_funding_rate(info['gate_id']))
            funding_tasks.append(self.mexc.fetch_funding_rate(info['mexc_id']))
        funding_results = await asyncio.gather(*funding_tasks, return_exceptions=True)

        idx = 0
        for base in self.pair_info.keys():
            fg = funding_results[idx]
            fm = funding_results[idx+1]
            funding_gate[base] = fg if not isinstance(fg, Exception) else 0.0
            funding_mexc[base] = fm if not isinstance(fm, Exception) else 0.0
            idx += 2

        valid_pairs = []
        pair_matching_sample = []
        for base, info in list(self.pair_info.items())[:10]:
            gate_id = info['gate_id']
            mexc_id = info['mexc_id']
            gate_symbol = self.gate.id_to_symbol.get(gate_id, gate_id)
            mexc_symbol = self.mexc.id_to_symbol.get(mexc_id, mexc_id)
            pair_matching_sample.append({
                'base': base,
                'gate_id': gate_id,
                'gate_symbol': gate_symbol,
                'gate_has': gate_symbol in tickers_gate,
                'mexc_id': mexc_id,
                'mexc_symbol': mexc_symbol,
                'mexc_has': mexc_symbol in tickers_mexc,
            })

        self.diagnostics['pair_matching_sample'] = pair_matching_sample

        for base, info in self.pair_info.items():
            gate_id = info['gate_id']
            mexc_id = info['mexc_id']
            gate_symbol = self.gate.id_to_symbol.get(gate_id, gate_id)
            mexc_symbol = self.mexc.id_to_symbol.get(mexc_id, mexc_id)
            if gate_symbol in tickers_gate and mexc_symbol in tickers_mexc:
                valid_pairs.append((base, info, gate_symbol, mexc_symbol))
                self.filter_stats['valid_tickers'] += 1

        tasks = []
        for base, info, gate_symbol, mexc_symbol in valid_pairs:
            tasks.append(
                self.analyze_pair(
                    base, info,
                    tickers_gate[gate_symbol],
                    tickers_mexc[mexc_symbol],
                    funding_gate.get(base, 0.0),
                    funding_mexc.get(base, 0.0)
                )
            )

        results = await asyncio.gather(*tasks, return_exceptions=True)
        opportunities = [res for res in results if isinstance(res, dict) and res.get('net_profit_pct', 0) > 0]

        self.diagnostics.update(self.scan_stats)
        self.diagnostics.update(self.filter_stats)
        self.diagnostics['gross_spread_samples'] = self.gross_spread_samples
        self.diagnostics['max_net_profit'] = max(self.all_net_profits) if self.all_net_profits else 0.0

        return opportunities

    async def close(self):
        await self.gate.close()
        await self.mexc.close()


# ==================================================
# ВСПОМОГАТЕЛЬНЫЕ ФУНКЦИИ
# ==================================================

def compute_slippage(order_book_side: List[List[float]], usd_amount: float) -> float:
    if not order_book_side:
        return float('inf')
    best_price = order_book_side[0][0]
    remaining_usd = usd_amount
    total_cost = 0.0
    total_qty = 0.0

    for price, qty in order_book_side:
        level_usd = price * qty
        if level_usd >= remaining_usd:
            total_cost += remaining_usd
            total_qty += remaining_usd / price
            remaining_usd = 0
            break
        else:
            total_cost += level_usd
            total_qty += qty
            remaining_usd -= level_usd

    if remaining_usd > 0:
        return float('inf')

    avg_price = total_cost / total_qty if total_qty > 0 else best_price
    return (avg_price - best_price) / best_price


def play_sound():
    js = """
    <script>
        var audio = new Audio('https://www.soundjay.com/misc/sounds/bell-ringing-05.mp3');
        audio.play();
    </script>
    """
    st.components.v1.html(js, height=0)


# ==================================================
# STREAMLIT UI
# ==================================================

def main():
    st.set_page_config(page_title="MACHINE SCANNER", layout="wide")
    st.title("📡 MACHINE SCANNER: Gate.io ↔ MEXC (v8.0)")

    try:
        gate_api_key = st.secrets["GATE_API_KEY"]
        gate_secret = st.secrets["GATE_SECRET"]
        mexc_api_key = st.secrets["MEXC_API_KEY"]
        mexc_secret = st.secrets["MEXC_SECRET"]
    except (KeyError, FileNotFoundError):
        gate_api_key = os.getenv("GATE_API_KEY", "")
        gate_secret = os.getenv("GATE_SECRET", "")
        mexc_api_key = os.getenv("MEXC_API_KEY", "")
        mexc_secret = os.getenv("MEXC_SECRET", "")

    if not all([gate_api_key, gate_secret, mexc_api_key, mexc_secret]):
        st.error("❌ API keys not found.")
        st.stop()

    if "opportunities" not in st.session_state:
        st.session_state.opportunities = []
    if "diagnostics" not in st.session_state:
        st.session_state.diagnostics = {}
    if "last_scan_time" not in st.session_state:
        st.session_state.last_scan_time = 0

    col1, col2, col3 = st.columns(3)
    with col1:
        if st.button("🔄 Scan Now", use_container_width=True):
            with st.spinner("Scanning..."):
                try:
                    scanner = ArbitrageScanner(
                        gate_api_key, gate_secret,
                        mexc_api_key, mexc_secret
                    )
                    loop = asyncio.new_event_loop()
                    asyncio.set_event_loop(loop)
                    opps = loop.run_until_complete(scanner.scan_all())
                    st.session_state.opportunities = opps
                    st.session_state.diagnostics = scanner.diagnostics
                    st.session_state.last_scan_time = time.time()
                    loop.run_until_complete(scanner.close())
                    loop.close()
                except Exception as e:
                    st.error(f"Scan failed: {e}")

    with col2:
        if st.button("🩺 Show Diagnostics", use_container_width=True):
            diag = st.session_state.get('diagnostics', {})
            if not diag:
                st.warning("No diagnostic data yet. Run a scan first.")
            else:
                st.info(f"Gate markets: {diag.get('gate_markets', '?')} | MEXC markets: {diag.get('mexc_markets', '?')}")
                st.info(f"Intersection: {diag.get('intersection', '?')} | Scanned pairs: {diag.get('scanned_bases', '?')}")
                if diag.get('ticker_errors'):
                    st.warning(f"⚠️ Ticker errors: {diag['ticker_errors']}")
                if diag.get('ticker_success'):
                    st.success(f"✅ Ticker success: {diag['ticker_success']}")
                if diag.get('orderbook_errors'):
                    st.warning(f"📖 Order book errors: {diag['orderbook_errors']}")
                with st.expander("Sample base assets"):
                    st.write(diag.get('sample_bases', []))
                with st.expander("📉 Gross Spread Sample (first 5 pairs)"):
                    samples = diag.get('gross_spread_samples', [])
                    if samples:
                        df_samples = pd.DataFrame(samples)
                        st.dataframe(df_samples)
                    else:
                        st.write("No samples.")

    with col3:
        st.metric("Last scan", time.strftime("%H:%M:%S", time.localtime(st.session_state.last_scan_time)) if st.session_state.last_scan_time else "Never")

    st.sidebar.header("📊 Filtering Statistics")
    diag = st.session_state.get('diagnostics', {})
    st.sidebar.metric("Total pairs scanned", diag.get('total_pairs', 0))
    st.sidebar.metric("Valid tickers", diag.get('valid_tickers', 0))
    st.sidebar.metric("Gross spread > 0", diag.get('gross_spread_positive', 0))
    st.sidebar.metric("Max Gross Spread (abs)", f"{max(abs(s['gross_spread_pct']) for s in diag.get('gross_spread_samples', []))*100:.6f}%" if diag.get('gross_spread_samples') else "N/A")
    st.sidebar.metric("Max Net Profit", f"{diag.get('max_net_profit', 0)*100:.6f}%")
    st.sidebar.metric("Skipped: low liquidity", diag.get('skipped_low_liquidity', 0))
    st.sidebar.metric("Skipped: slippage > 0.15%", diag.get('skipped_slippage', 0))
    st.sidebar.metric("Net profit > 0", diag.get('net_profit_positive', 0))
    st.sidebar.metric("Order book errors", diag.get('orderbook_errors', 0))

    auto_refresh = st.sidebar.checkbox("Auto‑refresh every 10s")

    opportunities = st.session_state.opportunities
    profitable = [o for o in opportunities if o.get('net_profit_pct', 0) > 0]
    high_profit = any(o['net_profit_pct'] > ALERT_PROFIT_THRESHOLD for o in profitable)

    if high_profit:
        play_sound()
        st.toast("🔥 HIGH PROFIT OPPORTUNITY! (>0.3%)", icon="🚨")

    if profitable:
        df_data = []
        for opp in sorted(profitable, key=lambda x: x['net_profit_pct'], reverse=True):
            df_data.append({
                "Pair": opp['pair'],
                "Net Profit %": f"{opp['net_profit_pct']*100:.4f}%",
                "Gate Price": f"${opp['gate_price']:.4f}",
                "MEXC Price": f"${opp['mexc_price']:.4f}",
                "Funding (G/M)": f"{opp['gate_funding']*100:.4f}% / {opp['mexc_funding']*100:.4f}%",
                "Gate URL": opp['gate_url'],
                "MEXC URL": opp['mexc_url'],
                "Direction": opp['direction'],
            })
        df = pd.DataFrame(df_data)

        st.subheader("🎯 Profitable Opportunities")
        cols = st.columns([2, 1.5, 1.5, 1.5, 2.5, 2.5])
        cols[0].write("**Pair**")
        cols[1].write("**Net Profit %**")
        cols[2].write("**Gate Price**")
        cols[3].write("**MEXC Price**")
        cols[4].write("**Funding (G/M)**")
        cols[5].write("**Actions**")

        for _, row in df.iterrows():
            cols = st.columns([2, 1.5, 1.5, 1.5, 2.5, 2.5])
            cols[0].write(row["Pair"])
            profit_pct = float(row["Net Profit %"].replace('%', ''))
            color = "green" if profit_pct > 0 else "red"
            cols[1].markdown(f"<span style='color:{color}; font-weight:bold'>{row['Net Profit %']}</span>", unsafe_allow_html=True)
            cols[2].write(row["Gate Price"])
            cols[3].write(row["MEXC Price"])
            cols[4].write(row["Funding (G/M)"])

            if "gate_short" in row["Direction"]:
                gate_action = "🔴 SHORT on Gate"
                mexc_action = "🟢 LONG on MEXC"
            else:
                gate_action = "🟢 LONG on Gate"
                mexc_action = "🔴 SHORT on MEXC"

            with cols[5]:
                btn_col1, btn_col2 = st.columns(2)
                with btn_col1:
                    st.link_button(gate_action, row["Gate URL"])
                with btn_col2:
                    st.link_button(mexc_action, row["MEXC URL"])

        with st.expander("Show raw data"):
            st.dataframe(df.drop(columns=["Gate URL", "MEXC URL"]))
    else:
        st.info("No profitable opportunities found. Check Max Net Profit in the sidebar – if it's positive, opportunities exist but not in current scan. Adjust slippage tolerance or fees.")

    if auto_refresh:
        time.sleep(10)
        st.rerun()


if __name__ == "__main__":
    main()