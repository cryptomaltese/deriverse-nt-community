//! Factories for the Deriverse data and execution clients (spec §2.4).

use std::{any::Any, cell::RefCell, rc::Rc};

use nautilus_common::{
    cache::CacheView,
    clients::{DataClient, ExecutionClient},
    clock::Clock,
    factories::{ClientConfig, DataClientFactory, ExecutionClientFactory},
};
use nautilus_live::ExecutionClientCore;
use nautilus_model::enums::{AccountType, OmsType};
use nautilus_model::identifiers::{AccountId, ClientId, TraderId};

use crate::common::consts::DERIVERSE_VENUE;
use crate::config::{DeriverseDataClientConfig, DeriverseExecClientConfig};
use crate::data::DeriverseDataClient;
use crate::execution::DeriverseExecutionClient;

impl ClientConfig for DeriverseDataClientConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl ClientConfig for DeriverseExecClientConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[derive(Debug, Default)]
pub struct DeriverseDataClientFactory;

impl DataClientFactory for DeriverseDataClientFactory {
    fn create(
        &self,
        name: &str,
        config: &dyn ClientConfig,
        _cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn DataClient>> {
        let cfg = config
            .as_any()
            .downcast_ref::<DeriverseDataClientConfig>()
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Invalid config type for DeriverseDataClientFactory; expected DeriverseDataClientConfig, was {config:?}"
                )
            })?
            .clone();
        Ok(Box::new(DeriverseDataClient::new(
            ClientId::from(name),
            cfg,
        )?))
    }

    fn name(&self) -> &str {
        "DERIVERSE"
    }

    fn config_type(&self) -> &str {
        "DeriverseDataClientConfig"
    }
}

/// Builds [`DeriverseExecutionClient`]s whose `AccountId` is the factory's
/// (spec §2.4).
#[derive(Clone, Debug)]
pub struct DeriverseExecutionClientFactory {
    account_id: AccountId,
}

impl DeriverseExecutionClientFactory {
    #[must_use]
    pub fn new(account_id: AccountId) -> Self {
        Self { account_id }
    }

    /// The client's core (spec §2.4): `OmsType::Netting`, `AccountType::Cash`,
    /// no base currency.
    #[must_use]
    pub fn core(&self, trader_id: TraderId, name: &str, cache: CacheView) -> ExecutionClientCore {
        ExecutionClientCore::new(
            trader_id,
            ClientId::from(name),
            *DERIVERSE_VENUE,
            OmsType::Netting,
            self.account_id,
            AccountType::Cash,
            None,
            cache,
        )
    }
}

impl ExecutionClientFactory for DeriverseExecutionClientFactory {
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
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Invalid config type for DeriverseExecutionClientFactory; expected DeriverseExecClientConfig, was {config:?}"
                )
            })?
            .clone();
        Ok(Box::new(DeriverseExecutionClient::new(
            self.core(trader_id, name, cache),
            cfg,
        )?))
    }

    fn name(&self) -> &str {
        "DERIVERSE"
    }

    fn config_type(&self) -> &str {
        "DeriverseExecClientConfig"
    }

    /// `true`: a node whose `submission_recovery_policy` is not
    /// `RetainUnresolved` does not build with this client (spec §2.4).
    fn requires_order_retention_on_command_timeout(&self) -> bool {
        true
    }
}
