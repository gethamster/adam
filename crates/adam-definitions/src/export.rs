//! The uniform value every slot module produces.

use std::sync::Arc;

use crate::agent::AgentDefinition;
use crate::channel::ChannelExport;
use crate::connection::{ConnectionDefinition, DynamicConnectionResult};
use crate::dynamic::DynamicDefinition;
use crate::extension::MountedExtension;
use crate::hook::HookDefinition;
use crate::instructions::{DynamicInstructionsResult, InstructionsDefinition};
use crate::instrumentation::InstrumentationExport;
use crate::memory::MemoryDefinition;
use crate::sandbox::SandboxDefinition;
use crate::schedule::ScheduleDefinition;
use crate::schedule_collection::DynamicSchedulesDefinition;
use crate::skill::{DynamicSkillResult, SkillDefinition};
use crate::subagent::{RemoteAgentDefinition, SubagentExport};
use crate::tool::{DynamicToolResult, ToolDefinition, WebSearchProvider};

/// What a slot module's `__adam_default()` returns. The slot directory decides which variants are
/// valid; the compiler reports a diagnostic for a mismatch.
#[derive(Clone)]
pub enum Export {
    Agent(Arc<AgentDefinition>),
    Subagent(SubagentExport),
    Tool(Arc<ToolDefinition>),
    DisabledTool,
    /// A `web_search` slot selecting a provider-executed search tool.
    WebSearch(WebSearchProvider),
    DynamicTools(Arc<DynamicDefinition<DynamicToolResult>>),
    Channel(Arc<dyn ChannelExport>),
    DisabledRoute,
    Schedule(Arc<ScheduleDefinition>),
    DynamicSchedules(Arc<DynamicSchedulesDefinition>),
    Skill(Arc<SkillDefinition>),
    DynamicSkills(Arc<DynamicDefinition<DynamicSkillResult>>),
    Instructions(Arc<InstructionsDefinition>),
    DynamicInstructions(Arc<DynamicDefinition<DynamicInstructionsResult>>),
    Hook(Arc<HookDefinition>),
    Memory(Arc<MemoryDefinition>),
    Sandbox(Arc<SandboxDefinition>),
    Connection(Arc<ConnectionDefinition>),
    DynamicConnections(Arc<DynamicDefinition<DynamicConnectionResult>>),
    Extension(Arc<MountedExtension>),
    Instrumentation(Arc<dyn InstrumentationExport>),
    DisabledInstrumentation,
}

macro_rules! export_from {
    ($($ty:ty => $variant:ident),* $(,)?) => {
        $(
            impl From<$ty> for Export {
                fn from(value: $ty) -> Self {
                    Export::$variant(Arc::new(value))
                }
            }
            impl From<Arc<$ty>> for Export {
                fn from(value: Arc<$ty>) -> Self {
                    Export::$variant(value)
                }
            }
        )*
    };
}

export_from! {
    AgentDefinition => Agent,
    ToolDefinition => Tool,
    ScheduleDefinition => Schedule,
    DynamicSchedulesDefinition => DynamicSchedules,
    SkillDefinition => Skill,
    InstructionsDefinition => Instructions,
    HookDefinition => Hook,
    MemoryDefinition => Memory,
    SandboxDefinition => Sandbox,
    ConnectionDefinition => Connection,
    MountedExtension => Extension,
    DynamicDefinition<DynamicToolResult> => DynamicTools,
    DynamicDefinition<DynamicSkillResult> => DynamicSkills,
    DynamicDefinition<DynamicInstructionsResult> => DynamicInstructions,
    DynamicDefinition<DynamicConnectionResult> => DynamicConnections,
}

impl From<SubagentExport> for Export {
    fn from(value: SubagentExport) -> Self {
        Export::Subagent(value)
    }
}
impl From<WebSearchProvider> for Export {
    fn from(value: WebSearchProvider) -> Self {
        Export::WebSearch(value)
    }
}
impl From<RemoteAgentDefinition> for Export {
    fn from(value: RemoteAgentDefinition) -> Self {
        Export::Subagent(SubagentExport::Remote(Arc::new(value)))
    }
}

impl Export {
    /// Stable variant name for diagnostics.
    pub fn kind(&self) -> &'static str {
        match self {
            Export::Agent(_) => "agent",
            Export::Subagent(_) => "subagent",
            Export::Tool(_) => "tool",
            Export::DisabledTool => "disabled-tool",
            Export::WebSearch(_) => "web-search",
            Export::DynamicTools(_) => "dynamic-tools",
            Export::Channel(_) => "channel",
            Export::DisabledRoute => "disabled-route",
            Export::Schedule(_) => "schedule",
            Export::DynamicSchedules(_) => "dynamic-schedules",
            Export::Skill(_) => "skill",
            Export::DynamicSkills(_) => "dynamic-skills",
            Export::Instructions(_) => "instructions",
            Export::DynamicInstructions(_) => "dynamic-instructions",
            Export::Hook(_) => "hook",
            Export::Memory(_) => "memory",
            Export::Sandbox(_) => "sandbox",
            Export::Connection(_) => "connection",
            Export::DynamicConnections(_) => "dynamic-connections",
            Export::Extension(_) => "extension",
            Export::Instrumentation(_) => "instrumentation",
            Export::DisabledInstrumentation => "disabled-instrumentation",
        }
    }
}

impl std::fmt::Debug for Export {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Export::{}", self.kind())
    }
}
