//! Portable storage operations for creator-owned schedule collections.

use std::any::Any;
use std::sync::Arc;

use adam_protocol::JsonValue;
use serde::{Deserialize, Serialize};

use crate::{BoxError, BoxFuture, CancelToken};

/// A provider-resolved schedule expression; relative delays resolve only at write time.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
pub enum ScheduleExpression {
    Cron {
        cron: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timezone: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        jitter: Option<u8>,
    },
    Single {
        at: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timezone: Option<String>,
    },
}

/// Timing submitted by an application or model, before relative delay resolution.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
pub enum ScheduleTiming {
    Cron {
        cron: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timezone: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        jitter: Option<u8>,
    },
    Single {
        at: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timezone: Option<String>,
    },
    Delay {
        minutes: u32,
    },
}

/// Public schedule state; backend payloads and creator credentials are never projected.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ScheduleState {
    Active,
    Inactive,
    Completed,
}

/// Public metadata for a single stored schedule.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleRecord {
    pub name: String,
    pub schedule_id: String,
    pub expression: ScheduleExpression,
    pub state: ScheduleState,
    pub created_at: i64,
    pub updated_at: i64,
}

/// A provider's page of metadata, without stored execution payloads.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SchedulePage {
    pub cursor: Option<String>,
    pub data: Vec<ScheduleRecord>,
}

/// Scoped provider list query.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduleList {
    pub cursor: Option<String>,
    pub limit: Option<u8>,
}

/// A provider create operation, already authorized and prepared by the collection client.
#[derive(Clone, Debug)]
pub struct ScheduleCreate {
    pub name: String,
    pub expression: ScheduleExpression,
    pub payload: JsonValue,
}

/// A provider patch; omitted fields preserve stored identity, ownership and target.
#[derive(Clone, Debug, Default)]
pub struct SchedulePatch {
    pub expression: Option<ScheduleExpression>,
    pub payload: Option<JsonValue>,
}

/// Provider-owned identity for a delivered occurrence.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ScheduleOccurrenceIdentity {
    pub collection: String,
    pub execution_id: String,
    pub name: String,
    pub schedule_id: String,
    pub scheduled_at: String,
}

/// An occurrence delivered directly by a configured in-process provider.
#[derive(Clone, Debug)]
pub struct ScheduleDelivery {
    pub payload: JsonValue,
    pub occurrence: ScheduleOccurrenceIdentity,
}

/// Trusted provider callback configured by runtime code, never deserialized from a request.
pub type ScheduleDeliverFn =
    Arc<dyn Fn(ScheduleDelivery) -> BoxFuture<'static, Result<(), BoxError>> + Send + Sync>;

/// Application destination supplied to a configured provider.
#[derive(Clone)]
pub struct ScheduleDeliveryTarget {
    pub key: String,
    pub deliver: Option<ScheduleDeliverFn>,
}

/// Current scoped operation context, built by the authenticated collection client.
#[derive(Clone)]
pub struct ScheduleProviderContext {
    pub abort: CancelToken,
    pub collection: String,
    pub namespace: String,
    pub operation_id: String,
    pub target: ScheduleDeliveryTarget,
}

/// Storage backend for all eight collection operations.
///
/// Implementations partition by collection and namespace. An operation ID is a retry hint,
/// not proof that a remote mutation committed. Only configured provider code owns delivery.
pub trait ScheduleProvider: Any + Send + Sync {
    fn kind(&self) -> &str;
    fn as_any(&self) -> &dyn Any;
    fn validate_expression(&self, _expression: &ScheduleExpression) -> Result<(), BoxError> {
        Ok(())
    }
    fn create(
        &self,
        context: ScheduleProviderContext,
        input: ScheduleCreate,
    ) -> BoxFuture<'_, Result<ScheduleRecord, BoxError>>;
    fn list(
        &self,
        context: ScheduleProviderContext,
        input: ScheduleList,
    ) -> BoxFuture<'_, Result<SchedulePage, BoxError>>;
    fn get(
        &self,
        context: ScheduleProviderContext,
        name: String,
    ) -> BoxFuture<'_, Result<Option<ScheduleRecord>, BoxError>>;
    fn update(
        &self,
        context: ScheduleProviderContext,
        name: String,
        patch: SchedulePatch,
    ) -> BoxFuture<'_, Result<ScheduleRecord, BoxError>>;
    fn enable(
        &self,
        context: ScheduleProviderContext,
        name: String,
    ) -> BoxFuture<'_, Result<ScheduleRecord, BoxError>>;
    fn disable(
        &self,
        context: ScheduleProviderContext,
        name: String,
    ) -> BoxFuture<'_, Result<ScheduleRecord, BoxError>>;
    fn invoke(
        &self,
        context: ScheduleProviderContext,
        name: String,
    ) -> BoxFuture<'_, Result<(), BoxError>>;
    fn delete(
        &self,
        context: ScheduleProviderContext,
        name: String,
    ) -> BoxFuture<'_, Result<bool, BoxError>>;
}
