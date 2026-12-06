# References

★ = read before starting the matching phase in [ROADMAP.md](ROADMAP.md).

## 1. Rust for a C++ developer
- ★ **The Rust Programming Language** ("the Book"), free online. Read the **Brown University interactive edition** (https://rust-book.cs.brown.edu/): it adds quizzes and ownership diagrams. Focus on ch. 4 (ownership), 8 (collections), 10 (generics, traits, lifetimes), 15–16 (smart pointers, concurrency). Skim the rest.
- ★ **Rustlings** (https://github.com/rust-lang/rustlings): small exercises that follow the Book's chapters. Fix code until it compiles and the tests pass.
- **Comprehensive Rust**, Google (https://google.github.io/comprehensive-rust/): a 4-day course for experienced C++/Java developers. Faster and terser than the Book.
- **A half-hour to learn Rust**, fasterthanli.me (https://fasterthanli.me/articles/a-half-hour-to-learn-rust): a quick tour of Rust syntax. Read it first.
- **Tour of Rust** (https://tourofrust.com): interactive step-by-step lessons with a code editor in the browser.
- **cheats.rs** (https://cheats.rs): a dense one-page cheat sheet for the whole language, useful for look-ups.
- **Rust by Example** (https://doc.rust-lang.org/rust-by-example/): look-up-by-example once you know the basics.
- **Learn Rust With Entirely Too Many Linked Lists** (https://rust-unofficial.github.io/too-many-lists/): why pointer-heavy structures are hard in Rust and how to write them anyway. Read before building the order book.
- ★ **Effective Rust**, David Drysdale. Written for C++ programmers; maps RAII, templates and move semantics onto Rust.
- **Rust for Rustaceans**, Jon Gjengset. Read once you're past the basics: API design, unsafe, variance, testing.
- ★ **Rust Atomics and Locks**, Mara Bos (free online). Memory ordering explained against the C++ memory model; needed for lock-free rings and SPSC queues.
- **The Rustonomicon**: the unsafe side, for when you write your own ring buffer or arena.
- **Tokio tutorial** (tokio.rs): only for the edges (gateways, telemetry), not the hot path.
- **Crust of Rust** videos, Jon Gjengset (YouTube): deep dives into lifetimes, iterators, smart pointers and atomics.

## 2. Crates to know about (use, or read before writing your own)
| Area | Crates |
|---|---|
| Binary feed parsing | `zerocopy` (has big-endian integer types), `bytemuck`, `nom`, `memmap2`, `flate2` |
| pcap (IEX HIST) | `pcap-parser`, `etherparse` |
| Low-latency primitives | `rtrb` (SPSC ring), `crossbeam` (`CachePadded`, channels), `disruptor` (LMAX-style), `core_affinity`, `quanta` (TSC clock) |
| Measurement | `criterion` / `divan` (benchmarks), `hdrhistogram`, `tracing` |
| Testing | `proptest` (order book invariants), `insta` (snapshot tests) |
| Data | `arrow`, `parquet` (arrow-rs), `polars` |
| Python bridge | `pyo3`, `maturin`, `numpy` (rust-numpy) |
| Inference in Rust | `ort` (ONNX Runtime), `tract` (pure-Rust ONNX), `candle`, `burn`, `tch` |
| Live gateways | `tokio`, `tokio-tungstenite`, `reqwest`, `serde`, `sonic-rs` / `simd-json` |
| Existing broker clients (reference only) | `apca` (Alpaca), `ibapi` (Interactive Brokers) |
| Existing ITCH parser (reference) | `itchy`: compare your parser's design and speed against it |

## 3. Projects to study before implementing
- ★ **hftbacktest** (github.com/nkaz001/hftbacktest): a Rust HFT backtester with Python bindings. Its docs on **queue position models** and **latency models** are the best practical write-up for Phase 3. It also has GLFT market-making examples.
- ★ **NautilusTrader** (github.com/nautechsystems/nautilus_trader): a Rust core with a Python API via PyO3. Study its order book, matching engine, and how one strategy runs in backtest and live. It's closest to the architecture in this repo.
- **barter-rs** (github.com/barter-rs/barter-rs): a pure-Rust, tokio-based trading framework. Useful for seeing how others split data, strategy and execution.
- **ABIDES / ABIDES-gym** (github.com/jpmorganchase/abides-jpmc-public): an agent-based market simulator. It addresses the "replay doesn't react to me" problem, at the cost of realism elsewhere.
- **mbt_gym** (github.com/JJJerome/mbt_gym): Gymnasium environments for model-based market making and execution (Avellaneda–Stoikov-style dynamics). Good for sanity-checking your RL setup on a known problem.
- **JAX-LOB**: a GPU-accelerated order book simulator for large-scale RL. Read the paper for its design ideas.
- ★ **CleanRL** (github.com/vwxyzjn/cleanrl): single-file PPO/SAC/DQN implementations. Read `ppo.py` line by line before using a library.
- **Stable-Baselines3** + **Gymnasium** docs, especially "Make your own custom environment".
- ★ **"How to Build a Fast Limit Order Book"**, WK Selph (2011 blog post). The classic design note on order book data structures.

## 4. Market data and specs (free)
- ★ **Nasdaq TotalView-ITCH 5.0 spec**: nasdaqtrader.com → Technical Support → Specifications → TotalView-ITCH 5.0.
- ★ **Nasdaq ITCH sample files**: https://emi.nasdaq.com/ITCH/ (full-day files named `MMDDYYYY.NASDAQ_ITCH50.gz`, plus BX and PSX ITCH). This is full order-by-order L3 data for all Nasdaq-listed stocks.
- **IEX HIST** (https://iextrading.com/trading/market-data/): free T+1 pcap downloads of DEEP (depth by price level) and TOPS (top of book), trailing 12 months, no registration. Alpaca's free real-time feed is also IEX, so the venue is the same in sim and live.
- **IEX DEEP / TOPS / IEX-TP specs**: on the same IEX site.
- **LOBSTER sample files** (lobsterdata.com): Nasdaq order book reconstructions used in many academic papers. Handy for comparing your results with published ones.
- **FI-2010**: a benchmark order book dataset (Nordic stocks) from Ntakaris et al. 2018, used by DeepLOB.
- **Databento**: pay-as-you-go with free signup credits. Keep them for the futures phase (CME MDP 3.0, Eurex).
- ★ **Alpaca historical market data (free plan)**: full consolidated (SIP) trades, NBBO quotes and bars for every US stock **since 2016**. The only restriction is the most recent 15 minutes. Query with `feed=sip`. Top of book only, no depth, but ~10 years of it.
- **Tardis.dev**: tick-level crypto data (incremental L2 book, trades, options chains including Deribit) for many exchanges. The **first day of every month is free** without an API key, as CSV from datasets.tardis.dev.
- **Binance public data** (data.binance.vision): years of trades, aggregated trades and price bars, plus `bookDepth` and `bookTicker` for futures. Free bulk downloads.
- **Kaggle, Optiver Realized Volatility Prediction**: 2-level order book snapshots and trades for 112 stocks in 10-minute windows. Good for practising features; not enough for a simulator. **Optiver Trading at the Close** covers the Nasdaq closing auction.
- **Dukascopy**: free tick-by-tick bid/ask data for forex and CFDs.
- **FirstRate Data**: free tick data samples; paid packages are cheap.
- **NYSE**: older Daily TAQ specs point to sample files on the public FTP (`ftp.nyse.com/Historical Data Samples/`). Unconfirmed whether still online.
- **Databento**: the $125 signup credits **expire after 6 months**, so sign up only when you're ready to spend them. Good for full order-by-order (MBO) data on a few chosen days, e.g. CME futures.
- **Not useful for HFT:** the free tier of Massive (formerly Polygon.io) is end-of-day only with 2 years of history; Stooq and Yahoo only have daily bars.
- **Later, futures:** the CME MDP 3.0 (SBE) spec and the Eurex T7 EOBI spec. Both are free to download.

## 5. Books
- ★ **Algorithmic and High-Frequency Trading**, Cartea, Jaimungal & Penalva (2015). The core text for market making and execution as control problems; Phase 4 baselines come from here.
- **Trades, Quotes and Prices**, Bouchaud, Bonart, Donier & Gould (2018). Empirical microstructure: impact, order flow and queue dynamics.
- **Trading and Exchanges**, Larry Harris (2003). Market structure; mostly familiar to you, good to skim.
- ★ **Reinforcement Learning: An Introduction**, Sutton & Barto (2nd ed., free online).
- **Advances in Financial Machine Learning**, Marcos López de Prado (2018). Purged cross-validation, labeling and backtest overfitting.

## 6. Papers: microstructure and order books
- ★ Gould, Porter, Williams, McDonald, Fenn, Howison (2013). *Limit order books.* Quantitative Finance. A survey and the best starting point.
- Cont, Stoikov, Talreja (2010). *A stochastic model for order book dynamics.* Operations Research.
- ★ Cont, Kukanov, Stoikov (2014). *The price impact of order book events.* J. Financial Econometrics. Defines **order flow imbalance (OFI)**, a key feature.
- ★ Stoikov (2018). *The micro-price: a high-frequency estimator of future prices.* Quantitative Finance.
- Huang, Lehalle, Rosenbaum (2015). *Simulating and analyzing order book data: the queue-reactive model.* JASA. A simulator that reacts to you; a possible upgrade for Phase 3.
- ★ Moallemi, Yuan (2017). *A model for queue position valuation in a limit order book.* On why queue position matters and what it's worth.
- Budish, Cramton, Shim (2015). *The high-frequency trading arms race.* QJE. Context on why latency races exist.

## 7. Papers: classical market making and execution (your baselines)
- ★ Avellaneda, Stoikov (2008). *High-frequency trading in a limit order book.* Quantitative Finance.
- ★ Guéant, Lehalle, Fernandez-Tapia (2013). *Dealing with the inventory risk: a solution to the market making problem.* Math. & Financial Economics. The "GLFT" model; hftbacktest has an implementation.
- ★ Almgren, Chriss (2000). *Optimal execution of portfolio transactions.* Journal of Risk.

## 8. Papers: RL for trading
- ★ Nevmyvaka, Feng, Kearns (2006). *Reinforcement learning for optimized trade execution.* ICML. The first serious one; uses Nasdaq order book data.
- ★ Spooner, Fearnley, Savani, Koukorinis (2018). *Market making via reinforcement learning.* AAMAS. Introduces state design and dampened-PnL reward shaping.
- Spooner, Savani (2020). *Robust market making via adversarial reinforcement learning.* IJCAI.
- Ning, Lin, Jaimungal (2021). *Double deep Q-learning for optimal execution.* Applied Mathematical Finance.
- Lin, Beling (2020). *An end-to-end optimal trade execution framework based on proximal policy optimization.* IJCAI.
- Byrd, Hybinette, Balch (2020). *ABIDES: Towards high-fidelity multi-agent market simulation.* SIGSIM-PADS.
- Amrouni et al. (2021). *ABIDES-Gym: gym environments for multi-agent discrete event simulation and application to financial markets.* ICAIF.
- Jerome, Sánchez-Betancourt, Savani, Herdegen (2023). *mbt_gym: Reinforcement learning for model-based limit order book trading.* ICAIF.
- Frey et al. (2023). *JAX-LOB: A GPU-accelerated limit order book simulator to unlock large scale reinforcement learning for trading.* ICAIF.
- Zhang, Zohren, Roberts (2019). *DeepLOB: Deep convolutional neural networks for limit order books.* IEEE TSP. Supervised rather than RL, but the standard for learning from order book features.
- ★ Hambly, Xu, Yang (2023). *Recent advances in reinforcement learning in finance.* Mathematical Finance. A survey; use it as a map.
- Gašperov et al. (2021). *Reinforcement learning approaches to optimal market making.* Mathematics. A survey focused on market making.

## 9. RL fundamentals and practice
- ★ **Spinning Up in Deep RL** (OpenAI): concise theory plus code for policy gradients, PPO and SAC.
- **Hugging Face Deep RL Course**: free and hands-on, if you want exercises.
- ★ Schulman et al. (2017). *Proximal policy optimization algorithms.* arXiv:1707.06347.
- Haarnoja et al. (2018). *Soft actor-critic.* For continuous actions such as quote offsets.
- ★ Huang et al. (2022). *The 37 implementation details of proximal policy optimization.* ICLR blog track. Pairs with CleanRL.
- ★ Henderson et al. (2018). *Deep reinforcement learning that matters.* AAAI. On seeds, variance, and how easily RL results mislead.

## 10. Backtesting hygiene (don't fool yourself)
- ★ Bailey, Borwein, López de Prado, Zhu (2017). *The probability of backtest overfitting.* J. Computational Finance.
- Bailey, López de Prado (2014). *The deflated Sharpe ratio.* J. Portfolio Management.
