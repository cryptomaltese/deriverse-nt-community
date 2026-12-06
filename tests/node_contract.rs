//! The execution client inside a `LiveNode` (spec §2.4), offline over
//! `common::ScriptedRpc`. Under `SubmissionRecoveryPolicy::ResolveLocally`,
//! the policy that leaves the keeping of an unacknowledged order to its
//! client, the node's in-flight check exhausts its retries on an order whose
//! confirmation has not arrived, keeps the order in flight, and the later
//! confirmation's fills apply (Invariant 5). With the position check on, the
//! node leaves a filled order's position alone. A denied order is closed: the
//! node keeps nothing in flight for it.
//!
//! Those nodes are built around a factory of this file, which asks nothing of
//! the node's `submission_recovery_policy`. The crate's own factory asks for
//! `RetainUnresolved`: the last test builds a node with it under each policy.

mod common;

use std::cell::RefCell;
use std::fmt;
use std::rc::Rc;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use solana_pubkey::Pubkey;

use nautilus_common::actor::DataActor;
use nautilus_common::cache::CacheView;
use nautilus_common::clients::ExecutionClient;
use nautilus_common::clock::Clock;
use nautilus_common::enums::Environment;
use nautilus_common::factories::{ClientConfig, ExecutionClientFactory};
use nautilus_common::msgbus::{self, MessagingSwitchboard, ShareableMessageHandler, TypedHandler};
use nautilus_core::UnixNanos;
use nautilus_live::config::LiveExecutionEngineConfig;
use nautilus_live::execution::submission::{
    SubmissionRecoveryExhausted, SubmissionRecoveryPolicy, SubmissionRecoverySource,
};
use nautilus_live::node::{LiveNode, NodeRunMode};
use nautilus_model::enums::{OrderSide, OrderStatus, PositionSide, TimeInForce};
use nautilus_model::events::OrderEventAny;
use nautilus_model::identifiers::{ClientOrderId, InstrumentId, StrategyId, TraderId};
use nautilus_model::orders::Order;
use nautilus_model::types::{Price, Quantity};
use nautilus_trading::nautilus_strategy;
use nautilus_trading::strategy::{Strategy, StrategyConfig, StrategyCore};

use deriverse_nt::common::consts::{PROGRAM_ID, PROGRAM_VERSION};
use deriverse_nt::config::DeriverseExecClientConfig;
use deriverse_nt::data::instrument_from_meta;
use deriverse_nt::execution::DeriverseExecutionClient;
use deriverse_nt::factories::DeriverseExecutionClientFactory;
use deriverse_nt::tx::accounts::{resolve_directory, VenueContext};
use deriverse_nt::tx::keys::signer_pubkey;
use drv_models::state::types::{AssetRecord, AssetType};

use common::{
    account_id, client_primary_bytes, confirmed_status, fixture_logs, signing_key, trader_id,
    ScriptedRpc, SendScript, Seq, TX_SLOT, USDC_TOKEN_ID,
};

const CID: &str = "O-LATE";
/// The fixture transaction's order: its two fills sum to this quantity.
const QTY: &str = "0.064514173";
const PX: &str = "76.720000000";
/// Confirm polls answered "not yet" before the confirmation: 45 s at the
/// client's 500 ms poll interval, past the node's default in-flight budget
/// (a first check after 5 s, then one every 5 s to the fifth: about 30 s).
const POLLS_BEFORE_CONFIRMATION: usize = 90;

/// A process holds one `LiveNode` at a time: a test holds this from before
/// it builds its node until after the node is dropped.
static ONE_NODE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// The factory's client, over `rpc` and the test signer.
struct ScriptedFactory(Arc<ScriptedRpc>);

impl fmt::Debug for ScriptedFactory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ScriptedFactory")
    }
}

impl ExecutionClientFactory for ScriptedFactory {
    fn create(
        &self,
        trader_id: TraderId,
        name: &str,
        config: &dyn ClientConfig,
        cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn ExecutionClient>> {
        let cfg = config
            .as_any()
            .downcast_ref::<DeriverseExecClientConfig>()
            .context("a DeriverseExecClientConfig")?
            .clone();
        let core = DeriverseExecutionClientFactory::new(account_id()).core(trader_id, name, cache);
        Ok(Box::new(
            DeriverseExecutionClient::new(core, cfg)?.with_rpc(self.0.clone(), signing_key()),
        ))
    }

    fn name(&self) -> &str {
        "DERIVERSE"
    }

    fn config_type(&self) -> &str {
        "DeriverseExecClientConfig"
    }
}

/// Submits one LIMIT IOC BUY when it starts, post-only or not.
struct OneIoc {
    core: StrategyCore,
    instrument_id: InstrumentId,
    post_only: bool,
}

nautilus_strategy!(OneIoc);

impl fmt::Debug for OneIoc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("OneIoc")
    }
}

impl DataActor for OneIoc {
    fn on_start(&mut self) -> anyhow::Result<()> {
        let order = self.order().limit(
            self.instrument_id,
            OrderSide::Buy,
            Quantity::from(QTY),
            Price::from(PX),
            Some(TimeInForce::Ioc),
            None,
            Some(self.post_only),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Some(ClientOrderId::from(CID)),
        );
        self.submit_order(order, None, None, None)
    }
}

/// What a node did, in order: each order event (`Kind` for `CID`'s,
/// `Kind(<client order id>)` for any other order's) and the manager's
/// exhaustion diagnostic.
type Seen = Rc<RefCell<Vec<String>>>;

/// A node around the client over a scripted RPC, holding 12.34 USDC, with
/// instrument 0 cached and `OneIoc` added; `confirm` answers the order's
/// transaction.
async fn node_with(
    exec_engine: LiveExecutionEngineConfig,
    confirm: SendScript,
    post_only: bool,
) -> (LiveNode, Seen) {
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let dir = resolve_directory(
        &ScriptedRpc::mainnet(),
        &Pubkey::from_str(PROGRAM_ID).expect("program id"),
        PROGRAM_VERSION,
    )
    .await
    .expect("offline directory");
    let ctx = VenueContext::new(dir, signer_pubkey(&signing_key()));
    // So connect emits an `AccountState` and the order passes the risk
    // engine's balance check.
    rpc.set_account(
        &ctx.client_primary.to_string(),
        &[200],
        client_primary_bytes(&[AssetRecord {
            asset_id: AssetType::Token as u32 | USDC_TOKEN_ID,
            temp_id: 0,
            value: 12_340_000,
        }]),
    );
    rpc.set_send_scripts(vec![confirm]);

    let mut node = LiveNode::builder(trader_id(), Environment::Live)
        .expect("builder")
        .with_exec_engine_config(exec_engine)
        .add_exec_client(
            None,
            Box::new(ScriptedFactory(rpc)),
            Box::new(DeriverseExecClientConfig::default()),
        )
        .expect("execution client")
        .build()
        .expect("node");
    let (instrument_id, instrument) =
        instrument_from_meta(&ctx.dir.instruments[&0], &ctx.dir, UnixNanos::default())
            .expect("spot instrument");
    node.kernel()
        .cache()
        .borrow_mut()
        .add_instrument(instrument)
        .expect("cache instrument");
    node.add_strategy(OneIoc {
        core: StrategyCore::new(StrategyConfig {
            strategy_id: Some(StrategyId::from("ONE-001")),
            ..Default::default()
        }),
        instrument_id,
        post_only,
    })
    .expect("strategy");

    let seen = Seen::default();
    let log = seen.clone();
    msgbus::subscribe_order_events(
        "events.order.*".into(),
        TypedHandler::from(move |e: &OrderEventAny| {
            let kind = match e {
                OrderEventAny::Initialized(_) => "Initialized".to_owned(),
                OrderEventAny::Denied(d) => format!("Denied({})", d.reason),
                OrderEventAny::Submitted(_) => "Submitted".to_owned(),
                OrderEventAny::Accepted(_) => "Accepted".to_owned(),
                OrderEventAny::Filled(_) => "Filled".to_owned(),
                OrderEventAny::Rejected(_) => "Rejected".to_owned(),
                OrderEventAny::Canceled(_) => "Canceled".to_owned(),
                _ => "Other".to_owned(),
            };
            log.borrow_mut()
                .push(if e.client_order_id() == ClientOrderId::from(CID) {
                    kind
                } else {
                    format!("{kind}({})", e.client_order_id())
                });
        }),
        None,
    );
    let log = seen.clone();
    msgbus::subscribe_any(
        MessagingSwitchboard::submission_recovery_exhausted_topic().into(),
        ShareableMessageHandler::from_typed(move |d: &SubmissionRecoveryExhausted| {
            assert_eq!(d.client_order_id, ClientOrderId::from(CID));
            assert_eq!(d.source, SubmissionRecoverySource::Inflight);
            log.borrow_mut()
                .push(format!("Exhausted({})", d.retry_count));
        }),
        None,
    );
    (node, seen)
}

/// Run `node` until `n` `last` events of `CID` are seen (180 s at most),
/// then `settle` longer, then stop it; the run's result.
async fn run_until(
    node: &mut LiveNode,
    seen: &Seen,
    (n, last): (usize, &str),
    settle: Duration,
) -> anyhow::Result<()> {
    let handle = node.handle();
    let driver = async {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(180);
        while seen.borrow().iter().filter(|s| *s == last).count() < n
            && tokio::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        tokio::time::sleep(settle).await;
        handle.stop();
    };
    tokio::join!(node.run_with_mode(NodeRunMode::Hosted), driver).0
}

#[tokio::test(start_paused = true)]
async fn a_confirmation_after_the_inflight_budget_still_fills_the_order() {
    let _one_node = ONE_NODE.lock().await;
    let mut late = SendScript::confirmed(TX_SLOT, fixture_logs("tx_2m7vZAmp"));
    late.status = Seq::of(
        std::iter::repeat_n(None, POLLS_BEFORE_CONFIRMATION)
            .chain([Some(confirmed_status(TX_SLOT, None))]),
    );
    // In-flight check every 2 s, threshold 5 s, 5 retries (the defaults).
    // The policy is named, not left at the node's default. The default,
    // `RetainUnresolved`, keeps every client's unacknowledged order whatever
    // the client answers; under `ResolveLocally` the client's answer keeps it.
    let config = LiveExecutionEngineConfig {
        submission_recovery_policy: SubmissionRecoveryPolicy::ResolveLocally,
        ..Default::default()
    };
    let (mut node, seen) = node_with(config, late, false).await;
    let ran = run_until(&mut node, &seen, (2, "Filled"), Duration::ZERO).await;

    assert_eq!(
        *seen.borrow(),
        [
            "Initialized",
            "Submitted",
            "Exhausted(5)",
            "Accepted",
            "Filled",
            "Filled"
        ]
    );
    let cache = node.kernel().cache();
    let order = cache
        .borrow()
        .order(&ClientOrderId::from(CID))
        .map(|o| o.clone())
        .expect("cached order");
    assert_eq!(order.status(), OrderStatus::Filled);
    assert_eq!(order.filled_qty(), Quantity::from(QTY));
    // Nothing is left unresolved, so the node stops clean.
    ran.expect("node run");
    node.dispose();
}

#[tokio::test(start_paused = true)]
async fn the_position_check_leaves_a_spot_holding_open() {
    let _one_node = ONE_NODE.lock().await;
    // The position check on, every second (off by default): threshold 5 s,
    // 3 retries.
    let config = LiveExecutionEngineConfig {
        position_check_interval_secs: Some(1.0),
        ..Default::default()
    };
    let confirm = SendScript::confirmed(TX_SLOT, fixture_logs("tx_2m7vZAmp"));
    let (mut node, seen) = node_with(config, confirm, false).await;
    // Past the check's own budget.
    let ran = run_until(&mut node, &seen, (2, "Filled"), Duration::from_secs(60)).await;

    // No order but ours: the node closed nothing against the client's empty
    // position reports.
    assert_eq!(
        *seen.borrow(),
        ["Initialized", "Submitted", "Accepted", "Filled", "Filled"]
    );
    let cache = node.kernel().cache();
    let held: Vec<_> = cache
        .borrow()
        .positions_open(None, None, None, None, None)
        .iter()
        .map(|p| (p.side, p.quantity))
        .collect();
    assert_eq!(held, [(PositionSide::Long, Quantity::from(QTY))]);
    ran.expect("node run");
    node.dispose();
}

#[tokio::test(start_paused = true)]
async fn a_denied_order_is_closed_and_nothing_stays_in_flight() {
    let _one_node = ONE_NODE.lock().await;
    let (mut node, seen) = node_with(
        LiveExecutionEngineConfig::default(),
        SendScript::default(),
        true,
    )
    .await;
    // Past the in-flight budget.
    let denied = "Denied(UNSUPPORTED_POST_ONLY)";
    let ran = run_until(&mut node, &seen, (1, denied), Duration::from_secs(60)).await;

    // Never submitted, and no exhaustion: the node tracked nothing for it.
    assert_eq!(*seen.borrow(), ["Initialized", denied]);
    let status = node
        .kernel()
        .cache()
        .borrow()
        .order(&ClientOrderId::from(CID))
        .map(|o| o.status());
    assert_eq!(status, Some(OrderStatus::Denied));
    ran.expect("node run");
    node.dispose();
}

/// The crate's factory tells the node that an order of this client must be
/// kept after a command times out
/// (`requires_order_retention_on_command_timeout`, spec §2.4). A node whose
/// `submission_recovery_policy` is `ResolveLocally` does not build with it;
/// one at `RetainUnresolved`, the node's default, does.
#[tokio::test]
async fn a_node_builds_with_the_factory_at_retain_unresolved_only() {
    let _one_node = ONE_NODE.lock().await;
    let build = |policy: SubmissionRecoveryPolicy| {
        let config = LiveExecutionEngineConfig {
            submission_recovery_policy: policy,
            ..Default::default()
        };
        LiveNode::builder(trader_id(), Environment::Live)
            .expect("builder")
            .with_exec_engine_config(config)
            .add_exec_client(
                None,
                Box::new(DeriverseExecutionClientFactory::new(account_id())),
                Box::new(DeriverseExecClientConfig::default()),
            )
            .expect("execution client")
            .build()
    };
    let refused = build(SubmissionRecoveryPolicy::ResolveLocally)
        .expect_err("ResolveLocally: the factory's requirement is not met");
    assert!(
        refused
            .to_string()
            .contains("requires submission_recovery_policy=RetainUnresolved"),
        "{refused:#}"
    );
    assert_eq!(
        LiveExecutionEngineConfig::default().submission_recovery_policy,
        SubmissionRecoveryPolicy::RetainUnresolved
    );
    let mut node = build(SubmissionRecoveryPolicy::RetainUnresolved).expect("RetainUnresolved");
    node.dispose();
}
