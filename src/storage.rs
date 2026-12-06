use std::collections::BTreeMap;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use arrow_array::{
    Array, ArrayRef, Float64Array, RecordBatch, TimestampNanosecondArray, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use chrono::{DateTime, NaiveDate, Utc};
use chrono_tz::America::New_York;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;

use crate::alpaca::{Bar, Feed};

pub fn bars_path(root: &Path, feed: Feed, symbol: &str, date: NaiveDate) -> PathBuf {
    root.join(feed.as_str())
        .join("bars_1min")
        .join(symbol)
        .join(format!("{date}.parquet"))
}

pub fn normalize_symbol(symbol: &str) -> Result<String> {
    let symbol = symbol.trim().to_ascii_uppercase();
    let valid_chars = symbol.chars().all(|c| c.is_ascii_alphanumeric() || c == '.');
    if symbol.is_empty() || symbol.len() > 12 || !valid_chars || symbol.starts_with('.') {
        bail!("invalid symbol '{symbol}': use letters, digits and '.' only");
    }
    Ok(symbol)
}

pub type Catalog = BTreeMap<String, BTreeMap<String, Vec<NaiveDate>>>;

pub fn list_catalog(root: &Path) -> Result<Catalog> {
    let mut catalog = Catalog::new();
    for feed in [Feed::Iex, Feed::Sip] {
        let feed_dir = root.join(feed.as_str()).join("bars_1min");
        if !feed_dir.is_dir() {
            continue;
        }
        let symbols = catalog.entry(feed.as_str().to_string()).or_default();
        for symbol_entry in fs::read_dir(&feed_dir)? {
            let symbol_dir = symbol_entry?.path();
            let Some(symbol) = symbol_dir.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            let mut dates = Vec::new();
            for file_entry in fs::read_dir(&symbol_dir)? {
                let path = file_entry?.path();
                if path.extension().is_some_and(|ext| ext == "parquet")
                    && let Some(date) = path
                        .file_stem()
                        .and_then(|stem| stem.to_str())
                        .and_then(|stem| stem.parse::<NaiveDate>().ok())
                {
                    dates.push(date);
                }
            }
            dates.sort();
            symbols.insert(symbol.to_string(), dates);
        }
    }
    Ok(catalog)
}

pub fn read_bars_range(
    root: &Path,
    feed: Feed,
    symbol: &str,
    start: NaiveDate,
    end: NaiveDate,
) -> Result<Vec<Bar>> {
    let mut bars = Vec::new();
    for date in start.iter_days().take_while(|date| *date <= end) {
        let path = bars_path(root, feed, symbol, date);
        if path.exists() {
            bars.extend(read_bars(&path)?);
        }
    }
    Ok(bars)
}

pub fn trading_date(ts: DateTime<Utc>) -> NaiveDate {
    ts.with_timezone(&New_York).date_naive()
}

pub fn split_by_trading_date(bars: Vec<Bar>) -> BTreeMap<NaiveDate, Vec<Bar>> {
    let mut days: BTreeMap<NaiveDate, Vec<Bar>> = BTreeMap::new();
    for bar in bars {
        days.entry(trading_date(bar.ts)).or_default().push(bar);
    }
    days
}

pub fn bars_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            false,
        ),
        Field::new("open", DataType::Float64, false),
        Field::new("high", DataType::Float64, false),
        Field::new("low", DataType::Float64, false),
        Field::new("close", DataType::Float64, false),
        Field::new("volume", DataType::UInt64, false),
        Field::new("trade_count", DataType::UInt64, false),
        Field::new("vwap", DataType::Float64, false),
    ]))
}

pub fn bars_to_batch(bars: &[Bar]) -> Result<RecordBatch> {
    let ts = bars
        .iter()
        .map(|bar| bar.ts.timestamp_nanos_opt().context("timestamp out of i64 nanosecond range"))
        .collect::<Result<Vec<i64>>>()?;
    let f64_column = |field: fn(&Bar) -> f64| -> ArrayRef {
        Arc::new(Float64Array::from_iter_values(bars.iter().map(field)))
    };
    let u64_column = |field: fn(&Bar) -> u64| -> ArrayRef {
        Arc::new(UInt64Array::from_iter_values(bars.iter().map(field)))
    };

    let columns = vec![
        Arc::new(TimestampNanosecondArray::from(ts).with_timezone("UTC")) as ArrayRef,
        f64_column(|bar| bar.open),
        f64_column(|bar| bar.high),
        f64_column(|bar| bar.low),
        f64_column(|bar| bar.close),
        u64_column(|bar| bar.volume),
        u64_column(|bar| bar.trade_count),
        f64_column(|bar| bar.vwap),
    ];
    Ok(RecordBatch::try_new(bars_schema(), columns)?)
}

pub fn write_bars(path: &Path, bars: &[Bar]) -> Result<()> {
    check_strictly_increasing(bars)?;
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    }

    let batch = bars_to_batch(bars)?;
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .build();
    let tmp = path.with_extension("parquet.tmp");
    let file = File::create(&tmp).with_context(|| format!("creating {}", tmp.display()))?;
    let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(props))?;
    writer.write(&batch)?;
    writer.close()?;
    fs::rename(&tmp, path).with_context(|| format!("renaming to {}", path.display()))?;
    Ok(())
}

pub fn read_bars(path: &Path) -> Result<Vec<Bar>> {
    let file = File::open(path).with_context(|| format!("opening {}", path.display()))?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;

    let mut bars = Vec::new();
    for batch in reader {
        let batch = batch?;
        let ts = column::<TimestampNanosecondArray>(&batch, "ts")?;
        let open = column::<Float64Array>(&batch, "open")?;
        let high = column::<Float64Array>(&batch, "high")?;
        let low = column::<Float64Array>(&batch, "low")?;
        let close = column::<Float64Array>(&batch, "close")?;
        let volume = column::<UInt64Array>(&batch, "volume")?;
        let trade_count = column::<UInt64Array>(&batch, "trade_count")?;
        let vwap = column::<Float64Array>(&batch, "vwap")?;
        for i in 0..batch.num_rows() {
            bars.push(Bar {
                ts: DateTime::from_timestamp_nanos(ts.value(i)),
                open: open.value(i),
                high: high.value(i),
                low: low.value(i),
                close: close.value(i),
                volume: volume.value(i),
                trade_count: trade_count.value(i),
                vwap: vwap.value(i),
            });
        }
    }
    Ok(bars)
}

fn column<'a, T: Array + 'static>(batch: &'a RecordBatch, name: &str) -> Result<&'a T> {
    batch
        .column_by_name(name)
        .with_context(|| format!("missing column '{name}'"))?
        .as_any()
        .downcast_ref::<T>()
        .with_context(|| format!("column '{name}' has an unexpected type"))
}

fn check_strictly_increasing(bars: &[Bar]) -> Result<()> {
    if let Some(pair) = bars.windows(2).find(|pair| pair[0].ts >= pair[1].ts) {
        bail!(
            "bar timestamps must be strictly increasing, found {} then {}",
            pair[0].ts,
            pair[1].ts
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bar(ts: &str, close: f64) -> Bar {
        Bar {
            ts: ts.parse().unwrap(),
            open: close - 0.1,
            high: close + 0.2,
            low: close - 0.3,
            close,
            volume: 1_000,
            trade_count: 12,
            vwap: close - 0.05,
        }
    }

    #[test]
    fn builds_path_from_feed_symbol_and_date() {
        let date = NaiveDate::from_ymd_opt(2024, 6, 3).unwrap();
        let path = bars_path(Path::new("data"), Feed::Sip, "AAPL", date);
        assert_eq!(path, Path::new("data/sip/bars_1min/AAPL/2024-06-03.parquet"));
    }

    #[test]
    fn assigns_bars_to_new_york_date() {
        let date = |s: &str| trading_date(s.parse().unwrap()).to_string();
        assert_eq!(date("2024-06-04T03:59:00Z"), "2024-06-03");
        assert_eq!(date("2024-06-04T04:00:00Z"), "2024-06-04");
        assert_eq!(date("2024-01-03T04:59:00Z"), "2024-01-02");
        assert_eq!(date("2024-01-03T05:00:00Z"), "2024-01-03");
    }

    #[test]
    fn splits_bars_by_trading_date() {
        let bars = vec![
            bar("2024-06-03T13:30:00Z", 193.0),
            bar("2024-06-03T23:59:00Z", 194.0),
            bar("2024-06-04T13:30:00Z", 195.0),
        ];
        let days = split_by_trading_date(bars);
        let counts: Vec<_> = days.iter().map(|(d, b)| (d.to_string(), b.len())).collect();
        assert_eq!(counts, vec![("2024-06-03".to_string(), 2), ("2024-06-04".to_string(), 1)]);
    }

    #[test]
    fn parquet_round_trip_preserves_bars() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("iex/bars_1min/AAPL/2024-06-03.parquet");
        let bars = vec![
            bar("2024-06-03T13:30:00.123456789Z", 193.01),
            bar("2024-06-03T13:31:00Z", 193.10),
        ];
        write_bars(&path, &bars).unwrap();
        assert_eq!(read_bars(&path).unwrap(), bars);
        assert!(!path.with_extension("parquet.tmp").exists());
    }

    #[test]
    fn normalizes_and_validates_symbols() {
        assert_eq!(normalize_symbol(" aapl ").unwrap(), "AAPL");
        assert_eq!(normalize_symbol("BRK.B").unwrap(), "BRK.B");
        assert!(normalize_symbol("").is_err());
        assert!(normalize_symbol("../etc").is_err());
        assert!(normalize_symbol("AA/PL").is_err());
        assert!(normalize_symbol("..").is_err());
    }

    #[test]
    fn reads_a_date_range_and_lists_the_catalog() {
        let dir = tempfile::tempdir().unwrap();
        let day = |d: u32| NaiveDate::from_ymd_opt(2024, 6, d).unwrap();
        write_bars(
            &bars_path(dir.path(), Feed::Sip, "AAPL", day(3)),
            &[bar("2024-06-03T13:30:00Z", 1.0)],
        )
        .unwrap();
        write_bars(
            &bars_path(dir.path(), Feed::Sip, "AAPL", day(5)),
            &[bar("2024-06-05T13:30:00Z", 2.0), bar("2024-06-05T13:31:00Z", 3.0)],
        )
        .unwrap();

        let bars = read_bars_range(dir.path(), Feed::Sip, "AAPL", day(1), day(30)).unwrap();
        assert_eq!(bars.iter().map(|b| b.close).collect::<Vec<_>>(), vec![1.0, 2.0, 3.0]);
        assert!(read_bars_range(dir.path(), Feed::Iex, "AAPL", day(1), day(30)).unwrap().is_empty());

        let catalog = list_catalog(dir.path()).unwrap();
        assert_eq!(catalog["sip"]["AAPL"], vec![day(3), day(5)]);
        assert!(!catalog.contains_key("iex"));
    }

    #[test]
    fn rejects_unsorted_or_duplicate_bars() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("x.parquet");
        let duplicate = vec![bar("2024-06-03T13:30:00Z", 1.0), bar("2024-06-03T13:30:00Z", 2.0)];
        assert!(write_bars(&path, &duplicate).is_err());
        let unsorted = vec![bar("2024-06-03T13:31:00Z", 1.0), bar("2024-06-03T13:30:00Z", 2.0)];
        assert!(write_bars(&path, &unsorted).is_err());
    }
}
