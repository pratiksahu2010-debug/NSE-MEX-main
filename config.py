"""
NSE F&O Momentum Explosion Signal Bot - Configuration
Configurable parameters for trading signals, WebSocket, database, and Telegram.
"""

import os
from dotenv import load_dotenv
from datetime import time
from pathlib import Path
from pydantic import BaseModel, Field, field_validator, ConfigDict
from typing import List, Optional

load_dotenv()


class Settings(BaseModel):
    """Main configuration settings loaded from environment variables."""

    # === Database Configuration ===
    database_url: str = Field(
        default="",
        description="Neon PostgreSQL async connection URL",
    )
    sqlalchemy_pool_size: int = Field(default=2, ge=1, le=20)
    sqlalchemy_max_overflow: int = Field(default=1, ge=0, le=100)
    sqlalchemy_pool_timeout: int = Field(default=30, ge=1, le=300)

    # === Market Data Provider Configuration ===
    market_data_provider: str = Field(
        default="nse_socket_client", description="Market data provider name"
    )
    market_data_api_key: Optional[str] = Field(
        default=None, description="API key for market data provider"
    )
    market_data_api_secret: Optional[str] = Field(
        default=None, description="API secret for market data provider"
    )
    angelone_client_code: Optional[str] = Field(default=None, description="Angel One client code")
    angelone_pin: Optional[str] = Field(default=None, description="Angel One trading PIN")
    angelone_totp_secret: Optional[str] = Field(default=None, description="Angel One TOTP seed")

    # === Telegram Configuration ===
    telegram_bot_token: Optional[str] = Field(
        default=None, description="Telegram Bot API token"
    )
    telegram_chat_id: Optional[str] = Field(
        default=None, description="Telegram chat ID for signal delivery"
    )
    telegram_rate_limit: int = Field(
        default=1, ge=1, description="Min seconds between Telegram messages"
    )

    # === Signal Configuration ===
    signal_mode: str = Field(
        default="SIGNAL_ONLY", description="Trading mode: SIGNAL_ONLY or LIVE"
    )
    orders_enabled: bool = Field(
        default=False, description="Enable order placement (must be false for signal-only)"
    )

    # === EMA Configuration ===
    ema_fast: int = Field(default=9, ge=1, le=50, description="Fast EMA period")
    ema_slow: int = Field(default=21, ge=1, le=100, description="Slow EMA period")

    # === ADX Configuration ===
    adx_threshold_b: int = Field(
        default=22, ge=10, le=50, description="ADX threshold for Grade B signals"
    )
    adx_threshold_a: int = Field(
        default=25, ge=10, le=50, description="ADX threshold for Grade A signals"
    )
    adx_period: int = Field(default=14, ge=1, le=30, description="ADX period")

    # === RVOL Configuration ===
    rvol_threshold_b: float = Field(
        default=1.5, ge=1.0, le=5.0, description="RVOL threshold for Grade B"
    )
    rvol_threshold_a: float = Field(
        default=2.0, ge=1.0, le=5.0, description="RVOL threshold for Grade A"
    )

    # === ATR Configuration ===
    atr_period: int = Field(default=14, ge=1, le=30, description="ATR period")
    atr_multiplier_b: float = Field(
        default=1.2, ge=0.5, le=3.0, description="ATR multiplier for Grade B"
    )
    atr_multiplier_a: float = Field(
        default=1.5, ge=0.5, le=3.0, description="ATR multiplier for Grade A"
    )

    # === Signal Cooldown ===
    signal_cooldown_candles: int = Field(default=4, ge=0, le=20, description="Completed candles to wait after an alert per symbol")

    # === Candle Close Position Configuration ===
    close_position_pct_b: float = Field(
        default=25.0, ge=5.0, le=50.0, description="Close position % for Grade B"
    )
    close_position_pct_a: float = Field(
        default=20.0, ge=5.0, le=50.0, description="Close position % for Grade A"
    )

    # === WebSocket Configuration ===
    ws_symbols: List[str] = Field(
        default_factory=list, description="List of NSE F&O symbols to watch"
    )
    max_active_symbols: int = Field(
        default=75, ge=1, le=500, description="Maximum active underlying symbols subscribed on the live feed"
    )
    ws_timeframe: str = Field(default="5min", description="WebSocket candle timeframe")
    ws_heartbeat_interval: int = Field(
        default=30, ge=5, le=120, description="WebSocket heartbeat interval in seconds"
    )
    ws_reconnect_attempts: int = Field(
        default=10, ge=1, le=50, description="Max WebSocket reconnect attempts"
    )
    ws_reconnect_base_delay: float = Field(
        default=2.0, ge=0.5, le=30.0, description="Base reconnect delay in seconds"
    )
    ws_reconnect_jitter: float = Field(
        default=1.0, ge=0.0, le=5.0, description="Reconnect jitter factor"
    )

    # === Market Session Configuration ===
    market_open_time: time = Field(
        default=time(9, 15), description="NSE market open time (Asia/Kolkata)"
    )
    core_signal_start: time = Field(
        default=time(9, 30), description="Core signal generation start"
    )
    core_signal_end: time = Field(
        default=time(14, 45), description="Core signal generation end"
    )
    market_close_time: time = Field(
        default=time(15, 30), description="NSE market close time (Asia/Kolkata)"
    )
    timezone: str = Field(default="Asia/Kolkata", description="Trading timezone")
    log_level: str = Field(default="INFO", description="Application log level")

    # === Symbol Universe ===
    symbol_universe_file: Path = Field(
        default=Path("symbols_config.json"),
        description="Path to symbol universe configuration file",
    )
    exclude_illiquid: bool = Field(
        default=True, description="Exclude illiquid instruments"
    )

    # === Risk Management ===
    min_risk_reward: float = Field(
        default=1.5, ge=1.0, le=5.0, description="Minimum risk/reward ratio"
    )
    atr_stop_loss_multiplier: float = Field(
        default=1.5, ge=1.0, le=3.0, description="ATR multiplier for stop loss"
    )
    atr_target_multiplier_1: float = Field(
        default=1.5, ge=1.0, le=3.0, description="ATR multiplier for Target 1"
    )
    atr_target_multiplier_2: float = Field(
        default=2.0, ge=1.0, le=4.0, description="ATR multiplier for Target 2"
    )

    model_config = ConfigDict(env_prefix="BOT_", case_sensitive=False)

    @field_validator("signal_mode")
    @classmethod
    def validate_signal_mode(cls, v):
        if str(v).upper() != "SIGNAL_ONLY":
            raise ValueError("This repository is signal-only; SIGNAL_MODE must be SIGNAL_ONLY")
        return "SIGNAL_ONLY"

    @field_validator("orders_enabled")
    @classmethod
    def validate_orders_enabled(cls, v):
        if v:
            raise ValueError("Order placement is disabled in this signal-only bot")
        return False

    @field_validator("telegram_chat_id")
    @classmethod
    def validate_chat_id(cls, v):
        # Missing Telegram credentials are permitted for startup/liveness;
        # signal delivery module will log and skip until configured.
        if v and not v.startswith("-100") and len(v) < 5:
            raise ValueError("Telegram chat ID is too short")
        return v

    @field_validator("market_data_provider")
    @classmethod
    def validate_provider(cls, v):
        # Accept configured provider identifiers or base URLs without crashing ASGI import.
        value = str(v or "nse_socket_client").strip()
        return value or "nse_socket_client"


# Load settings from environment
def load_settings() -> Settings:
    """Load Render/local environment using documented unprefixed names."""
    signal_mode = os.getenv("SIGNAL_MODE", "SIGNAL_ONLY").strip().upper()
    orders_enabled = os.getenv("ORDERS_ENABLED", "false").strip().lower() == "true"
    if signal_mode != "SIGNAL_ONLY" or orders_enabled:
        raise ValueError("NSE-MEX is SIGNAL_ONLY; set SIGNAL_MODE=SIGNAL_ONLY and ORDERS_ENABLED=false")

    database_url = os.getenv("DATABASE_URL", "").strip()
    for prefix in ("postgres://", "postgresql://", "postgresql+asyncpg://", "postgresql+psycopg2://"):
        if database_url.startswith(prefix):
            database_url = database_url.replace(prefix, "postgresql+psycopg://", 1)
            break

    return Settings(
        database_url=database_url,
        sqlalchemy_pool_size=int(os.getenv("SQLALCHEMY_POOL_SIZE", "2")),
        sqlalchemy_max_overflow=int(os.getenv("SQLALCHEMY_MAX_OVERFLOW", "1")),
        sqlalchemy_pool_timeout=int(os.getenv("SQLALCHEMY_POOL_TIMEOUT", "20")),
        telegram_bot_token=os.getenv("TELEGRAM_BOT_TOKEN") or None,
        telegram_chat_id=os.getenv("TELEGRAM_CHAT_ID") or None,
        market_data_provider=os.getenv("MARKET_DATA_PROVIDER", "nse_socket_client"),
        market_data_api_key=os.getenv("MARKET_DATA_API_KEY"),
        market_data_api_secret=os.getenv("MARKET_DATA_API_SECRET"),
        angelone_client_code=os.getenv("ANGELONE_CLIENT_CODE"),
        angelone_pin=os.getenv("ANGELONE_PIN"),
        angelone_totp_secret=os.getenv("ANGELONE_TOTP_SECRET"),
        signal_mode=signal_mode,
        orders_enabled=False,
        max_active_symbols=int(os.getenv("MAX_ACTIVE_SYMBOLS", "75")),
        ema_fast=int(os.getenv("EMA_FAST", "9")),
        ema_slow=int(os.getenv("EMA_SLOW", "21")),
        adx_threshold_b=int(os.getenv("ADX_THRESHOLD_B", os.getenv("ADX_THRESHOLD", "22"))),
        adx_threshold_a=int(os.getenv("ADX_THRESHOLD_A", os.getenv("ADX_EXPLOSION_THRESHOLD", "25"))),
        adx_period=int(os.getenv("ADX_PERIOD", "14")),
        rvol_threshold_b=float(os.getenv("RVOL_THRESHOLD_B", os.getenv("RVOL_THRESHOLD", "1.5"))),
        rvol_threshold_a=float(os.getenv("RVOL_THRESHOLD_A", os.getenv("RVOL_EXPLOSION_THRESHOLD", "2.0"))),
        atr_period=int(os.getenv("ATR_PERIOD", "14")),
        atr_multiplier_b=float(os.getenv("ATR_MULTIPLIER_B", "1.2")),
        atr_multiplier_a=float(os.getenv("ATR_MULTIPLIER_A", "1.5")),
        close_position_pct_b=float(os.getenv("CLOSE_POSITION_PCT_B", "25")),
        close_position_pct_a=float(os.getenv("CLOSE_POSITION_PCT_A", "20")),
        signal_cooldown_candles=int(os.getenv("SIGNAL_COOLDOWN_CANDLES", "4")),
        atr_stop_loss_multiplier=float(os.getenv("ATR_STOP_LOSS_MULTIPLIER", "1.5")),
        atr_target_multiplier_1=float(os.getenv("ATR_TARGET_MULTIPLIER_1", "2.25")),
        atr_target_multiplier_2=float(os.getenv("ATR_TARGET_MULTIPLIER_2", "3.0")),
        min_risk_reward=float(os.getenv("MIN_RISK_REWARD", "1.5")),
        timezone=os.getenv("TIMEZONE", "Asia/Kolkata"),
        log_level=os.getenv("LOG_LEVEL", "INFO"),
    )


# Global settings instance
settings = load_settings()


class SymbolConfig(BaseModel):
    """Individual symbol configuration."""

    symbol: str = Field(description="NSE symbol identifier (e.g., RELIANCE, NIFTY)")
    expiry: Optional[str] = Field(default=None, description="Option expiry date")
    strike: Optional[float] = Field(default=None, description="Option strike price")
    option_type: Optional[str] = Field(
        default=None, description="CE (Call) or PE (Put)"
    )
    lot_size: Optional[int] = Field(default=None, description="Contract lot size")
    tick_size: Optional[float] = Field(default=None, description="Minimum price tick")

    @field_validator("symbol")
    @classmethod
    def validate_symbol(cls, v):
        if not v:
            raise ValueError("Symbol cannot be empty")
        return v.upper()


# Symbol universe configuration
def load_symbol_universe(filepath: Path = None) -> List[SymbolConfig]:
    """Load symbol universe from JSON configuration file.

    If filepath is None, uses the configured symbol_universe_file.
    """
    if filepath is None:
        filepath = settings.symbol_universe_file

    if not filepath.exists():
        # Return default F&O universe if file doesn't exist
        return _get_default_universe()

    import json
    with open(filepath, "r") as f:
        data = json.load(f)

    symbols = []
    for item in data:
        symbols.append(SymbolConfig(**item))

    return symbols


def _get_default_universe() -> List[SymbolConfig]:
    """Return the fixed 75-symbol NSE F&O universe used when Neon has no active list.

    The list prioritizes major index underlyings and widely traded F&O stocks.
    Angel One exact instrument resolution remains the final eligibility check.
    """
    default_symbols = [
        SymbolConfig(symbol="NIFTY"),
        SymbolConfig(symbol="BANKNIFTY"),
        SymbolConfig(symbol="FINNIFTY"),
        SymbolConfig(symbol="MIDCPNIFTY"),
        SymbolConfig(symbol="NIFTYNXT50"),
        SymbolConfig(symbol="RELIANCE"),
        SymbolConfig(symbol="HDFCBANK"),
        SymbolConfig(symbol="BHARTIARTL"),
        SymbolConfig(symbol="ICICIBANK"),
        SymbolConfig(symbol="SBIN"),
        SymbolConfig(symbol="TCS"),
        SymbolConfig(symbol="BAJFINANCE"),
        SymbolConfig(symbol="LT"),
        SymbolConfig(symbol="LICI"),
        SymbolConfig(symbol="KOTAKBANK"),
        SymbolConfig(symbol="HINDUNILVR"),
        SymbolConfig(symbol="INFY"),
        SymbolConfig(symbol="SUNPHARMA"),
        SymbolConfig(symbol="AXISBANK"),
        SymbolConfig(symbol="M&M"),
        SymbolConfig(symbol="MARUTI"),
        SymbolConfig(symbol="ADANIPORTS"),
        SymbolConfig(symbol="TITAN"),
        SymbolConfig(symbol="HCLTECH"),
        SymbolConfig(symbol="ETERNAL"),
        SymbolConfig(symbol="HINDALCO"),
        SymbolConfig(symbol="ITC"),
        SymbolConfig(symbol="ULTRACEMCO"),
        SymbolConfig(symbol="NTPC"),
        SymbolConfig(symbol="BAJAJFINSV"),
        SymbolConfig(symbol="ONGC"),
        SymbolConfig(symbol="JSWSTEEL"),
        SymbolConfig(symbol="HAL"),
        SymbolConfig(symbol="POWERGRID"),
        SymbolConfig(symbol="COALINDIA"),
        SymbolConfig(symbol="DMART"),
        SymbolConfig(symbol="SHRIRAMFIN"),
        SymbolConfig(symbol="TATASTEEL"),
        SymbolConfig(symbol="ADANIGREEN"),
        SymbolConfig(symbol="HINDZINC"),
        SymbolConfig(symbol="INDIGO"),
        SymbolConfig(symbol="GRASIM"),
        SymbolConfig(symbol="DIVISLAB"),
        SymbolConfig(symbol="ADANIENSOL"),
        SymbolConfig(symbol="IOC"),
        SymbolConfig(symbol="WIPRO"),
        SymbolConfig(symbol="TVSMOTOR"),
        SymbolConfig(symbol="SBILIFE"),
        SymbolConfig(symbol="TORNTPHARM"),
        SymbolConfig(symbol="DLF"),
        SymbolConfig(symbol="PIDILITIND"),
        SymbolConfig(symbol="JIOFIN"),
        SymbolConfig(symbol="SOLARINDS"),
        SymbolConfig(symbol="TECHM"),
        SymbolConfig(symbol="TRENT"),
        SymbolConfig(symbol="ABB"),
        SymbolConfig(symbol="MOTHERSON"),
        SymbolConfig(symbol="CHOLAFIN"),
        SymbolConfig(symbol="VBL"),
        SymbolConfig(symbol="CUMMINSIND"),
        SymbolConfig(symbol="PFC"),
        SymbolConfig(symbol="BHEL"),
        SymbolConfig(symbol="BPCL"),
        SymbolConfig(symbol="POLYCAB"),
        SymbolConfig(symbol="BRITANNIA"),
        SymbolConfig(symbol="UNIONBANK"),
        SymbolConfig(symbol="CGPOWER"),
        SymbolConfig(symbol="SIEMENS"),
        SymbolConfig(symbol="APOLLOHOSP"),
        SymbolConfig(symbol="PNB"),
        SymbolConfig(symbol="BANKBARODA"),
        SymbolConfig(symbol="MUTHOOTFIN"),
        SymbolConfig(symbol="TATAPOWER"),
        SymbolConfig(symbol="GAIL"),
        SymbolConfig(symbol="MARICO"),
    ]
    return default_symbols


# Signal grade configuration
class SignalGrades(BaseModel):
    """Signal grade thresholds and messaging."""

    grade_a_adx_threshold: int = Field(default=25, ge=10, le=50)
    grade_b_adx_threshold: int = Field(default=22, ge=10, le=50)
    grade_a_rvol: float = Field(default=2.0, ge=1.0, le=5.0)
    grade_b_rvol: float = Field(default=1.5, ge=1.0, le=5.0)
    grade_a_atr_multiplier: float = Field(default=1.5, ge=0.5, le=3.0)
    grade_b_atr_multiplier: float = Field(default=1.2, ge=0.5, le=3.0)
    grade_a_close_pct: float = Field(default=20.0, ge=5.0, le=50.0)
    grade_b_close_pct: float = Field(default=25.0, ge=5.0, le=50.0)
    grade_a_message: str = Field(
        default="🚀 MOMENTUM EXPLOSION\n🟩 BUY CALL (CE) — MOMENTUM EXPLOSION"
    )
    grade_b_message: str = Field(
        default="🟩 BUY CALL (CE) — EARLY MOMENTUM"
    )
    grade_a_put_message: str = Field(
        default="🚀 MOMENTUM EXPLOSION\n🟥 BUY PUT (PE) — MOMENTUM EXPLOSION"
    )
    grade_b_put_message: str = Field(
        default="🟥 BUY PUT (PE) — EARLY MOMENTUM"
    )

    model_config = ConfigDict(arbitrary_types_allowed=True)


signal_grades = SignalGrades()