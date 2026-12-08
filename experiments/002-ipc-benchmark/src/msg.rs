use bytemuck::{Pod, Zeroable};
use iceoryx2::prelude::*;
use serde::{Deserialize, Serialize};

pub const SYMBOL_COUNT: usize = 30;

pub const SYMBOLS: [&str; SYMBOL_COUNT] = [
    "AAPL", "MSFT", "NVDA", "AMZN", "GOOGL", "META", "TSLA", "AVGO", "AMD", "NFLX", "SPY", "QQQ",
    "IWM", "DIA", "JPM", "BAC", "XOM", "CVX", "WMT", "COST", "KO", "PEP", "DIS", "INTC", "CSCO",
    "ORCL", "CRM", "ADBE", "UBER", "PLTR",
];

pub const KIND_QUOTE: u8 = 0;
pub const KIND_TRADE: u8 = 1;
pub const KIND_BAR: u8 = 2;
pub const KIND_END: u8 = 255;

#[derive(Debug, Clone, Copy, Default, Pod, Zeroable, ZeroCopySend)]
#[repr(C)]
pub struct Event {
    pub seq: u64,
    pub send_ns: u64,
    pub ts_ns: i64,
    pub kind: u8,
    pub _pad: [u8; 3],
    pub symbol_idx: u32,
    pub price: f64,
    pub price2: f64,
    pub size: u64,
    pub size2: u64,
}

#[derive(Debug, Clone, Copy, Default, Pod, Zeroable, ZeroCopySend)]
#[repr(C)]
pub struct SymState {
    pub symbol: [u8; 16],
    pub trading_status: [u8; 4],
    pub reason: [u8; 8],
    pub subscription: u8,
    pub _pad: [u8; 3],
    pub last_quote: Event,
    pub last_trade: Event,
    pub day_volume: u64,
    pub last_update_ns: i64,
}

#[derive(Debug, Clone, Copy, Pod, Zeroable, ZeroCopySend)]
#[repr(C)]
pub struct Snapshot {
    pub seq: u64,
    pub send_ns: u64,
    pub ts_ns: i64,
    pub upstream: u8,
    pub session: u8,
    pub _pad: [u8; 2],
    pub symbol_count: u32,
    pub symbols: [SymState; SYMBOL_COUNT],
}

const _: () = assert!(size_of::<Event>() == 64);
const _: () = assert!(size_of::<SymState>() == 176);

pub fn symbol_bytes(name: &str) -> [u8; 16] {
    let mut out = [0u8; 16];
    out[..name.len()].copy_from_slice(name.as_bytes());
    out
}

pub fn make_event(seq: u64, send_ns: u64) -> Event {
    let kind = if seq.is_multiple_of(50) {
        KIND_BAR
    } else if seq % 5 == 1 {
        KIND_TRADE
    } else {
        KIND_QUOTE
    };
    let base = 100.0 + (seq % 1000) as f64 * 0.01;
    Event {
        seq,
        send_ns,
        ts_ns: send_ns as i64,
        kind,
        _pad: [0; 3],
        symbol_idx: (seq % SYMBOL_COUNT as u64) as u32,
        price: base,
        price2: base + 0.02,
        size: 100 + seq % 400,
        size2: 200 + seq % 300,
    }
}

pub fn end_event(send_ns: u64) -> Event {
    Event { kind: KIND_END, send_ns, ..Event::default() }
}

pub fn make_snapshot(seq: u64, send_ns: u64, last: &Event) -> Snapshot {
    let mut symbols = [SymState::default(); SYMBOL_COUNT];
    for (idx, state) in symbols.iter_mut().enumerate() {
        state.symbol = symbol_bytes(SYMBOLS[idx]);
        state.trading_status = *b"T\0\0\0";
        state.subscription = 1;
        state.last_quote = *last;
        state.last_trade = *last;
        state.day_volume = 1_000_000 + idx as u64;
        state.last_update_ns = send_ns as i64;
    }
    Snapshot {
        seq,
        send_ns,
        ts_ns: send_ns as i64,
        upstream: 1,
        session: 2,
        _pad: [0; 2],
        symbol_count: SYMBOL_COUNT as u32,
        symbols,
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum JsonMsg {
    Quote { seq: u64, send_ns: u64, symbol: String, ts_ns: i64, bid: f64, ask: f64, bid_size: u64, ask_size: u64 },
    Trade { seq: u64, send_ns: u64, symbol: String, ts_ns: i64, price: f64, size: u64 },
    Bar { seq: u64, send_ns: u64, symbol: String, ts_ns: i64, open: f64, close: f64, volume: u64 },
    Snapshot { seq: u64, send_ns: u64, upstream: String, session: String, symbols: Vec<JsonSymState> },
    End { send_ns: u64 },
}

#[derive(Debug, Serialize, Deserialize)]
pub struct JsonSymState {
    pub symbol: String,
    pub trading_status: String,
    pub subscription: String,
    pub bid: f64,
    pub ask: f64,
    pub last: f64,
    pub day_volume: u64,
    pub last_update_ns: i64,
}

impl JsonMsg {
    pub fn from_event(event: &Event) -> Self {
        let symbol = SYMBOLS[event.symbol_idx as usize].to_string();
        let (seq, send_ns, ts_ns) = (event.seq, event.send_ns, event.ts_ns);
        match event.kind {
            KIND_QUOTE => JsonMsg::Quote {
                seq, send_ns, symbol, ts_ns,
                bid: event.price, ask: event.price2, bid_size: event.size, ask_size: event.size2,
            },
            KIND_TRADE => JsonMsg::Trade { seq, send_ns, symbol, ts_ns, price: event.price, size: event.size },
            KIND_BAR => JsonMsg::Bar {
                seq, send_ns, symbol, ts_ns, open: event.price2, close: event.price, volume: event.size,
            },
            _ => JsonMsg::End { send_ns },
        }
    }

    pub fn from_snapshot(snapshot: &Snapshot) -> Self {
        let symbols = snapshot
            .symbols
            .iter()
            .map(|state| JsonSymState {
                symbol: String::from_utf8_lossy(&state.symbol).trim_end_matches('\0').to_string(),
                trading_status: "T".to_string(),
                subscription: "active".to_string(),
                bid: state.last_quote.price,
                ask: state.last_quote.price2,
                last: state.last_trade.price,
                day_volume: state.day_volume,
                last_update_ns: state.last_update_ns,
            })
            .collect();
        JsonMsg::Snapshot {
            seq: snapshot.seq,
            send_ns: snapshot.send_ns,
            upstream: "live".to_string(),
            session: "regular".to_string(),
            symbols,
        }
    }
}
