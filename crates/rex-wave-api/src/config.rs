//! Operator configuration (`Family::Config`, `StreamId::Config`, and `~/.config/rex-wave/config.toml`).

use crate::id::{IdemKey, InvalidId, ModelId, ProviderId, RunnerKind, SeatName, Seq};
use crate::wave::PermissionMode;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

fn canonical_key_err(raw: &str) -> InvalidId {
    InvalidId {
        what: "config key".into(),
        reason: format!("unknown config key '{raw}'"),
    }
}

/// High-level runner route selectable globally or per provider in `[runners]`.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum RunnerRoute {
    Bb,
    T3,
    Native,
}

impl RunnerRoute {
    pub const ALL: [RunnerRoute; 3] = [RunnerRoute::Bb, RunnerRoute::T3, RunnerRoute::Native];

    pub const fn as_str(self) -> &'static str {
        match self {
            RunnerRoute::Bb => "bb",
            RunnerRoute::T3 => "t3",
            RunnerRoute::Native => "native",
        }
    }

    pub const fn display_name(self) -> &'static str {
        match self {
            RunnerRoute::Bb => "BB",
            RunnerRoute::T3 => "T3",
            RunnerRoute::Native => "Native",
        }
    }

    pub const fn from_runner_kind(kind: RunnerKind) -> Self {
        match kind {
            RunnerKind::Bb => RunnerRoute::Bb,
            RunnerKind::T3 => RunnerRoute::T3,
            RunnerKind::Acp | RunnerKind::Claude | RunnerKind::Codex => RunnerRoute::Native,
        }
    }

    /// Maps this high-level route to the concrete [`RunnerKind`] for `provider`.
    pub fn resolve_for_provider(self, provider: &str) -> Result<RunnerKind, String> {
        let norm = provider.trim().to_ascii_lowercase();
        let is_agy = norm == "antigravity" || norm == "agy";
        match self {
            RunnerRoute::Bb => {
                if is_agy {
                    Err(
                        "provider 'antigravity' must route through T3 Code or Native ACP, never BB"
                            .into(),
                    )
                } else {
                    Ok(RunnerKind::Bb)
                }
            }
            RunnerRoute::T3 => Ok(RunnerKind::T3),
            RunnerRoute::Native => {
                if norm == "claude" || norm == "claude-code" || norm == "claudeagent" {
                    Ok(RunnerKind::Claude)
                } else if norm == "codex" {
                    Ok(RunnerKind::Codex)
                } else {
                    Ok(RunnerKind::Acp)
                }
            }
        }
    }
}

/// Default workspace checkout strategy for a harness profile in `[harnesses.<provider>]`.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, JsonSchema,
)]
#[serde(rename_all = "kebab-case")]
pub enum WorkspaceStrategy {
    ProjectDefault,
    ManagedWorktree,
}

impl WorkspaceStrategy {
    pub const fn as_str(self) -> &'static str {
        match self {
            WorkspaceStrategy::ProjectDefault => "project-default",
            WorkspaceStrategy::ManagedWorktree => "managed-worktree",
        }
    }
}

/// Canonical harness slots configured under `[runners]` and `[harnesses.<slot>]`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum HarnessProvider {
    Claude,
    Codex,
    Agy,
    Opencode,
}

impl HarnessProvider {
    pub const ALL: [HarnessProvider; 4] = [
        HarnessProvider::Claude,
        HarnessProvider::Codex,
        HarnessProvider::Agy,
        HarnessProvider::Opencode,
    ];

    pub const fn slug(self) -> &'static str {
        match self {
            HarnessProvider::Claude => "claude",
            HarnessProvider::Codex => "codex",
            HarnessProvider::Agy => "agy",
            HarnessProvider::Opencode => "opencode",
        }
    }

    pub const fn label(self) -> &'static str {
        match self {
            HarnessProvider::Claude => "Claude",
            HarnessProvider::Codex => "Codex",
            HarnessProvider::Agy => "AGY",
            HarnessProvider::Opencode => "OpenCode",
        }
    }

    pub fn parse_slot(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "claude" | "claude-code" | "claudeagent" => Some(HarnessProvider::Claude),
            "codex" => Some(HarnessProvider::Codex),
            "agy" | "antigravity" => Some(HarnessProvider::Agy),
            "opencode" | "open-code" => Some(HarnessProvider::Opencode),
            _ => None,
        }
    }
}

/// `[runners]` section of `config.toml`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RunnersConfig {
    /// Global default runner when a provider has no override (`None` follows daemon `--runner` / environment detection).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_runner: Option<RunnerRoute>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claude: Option<RunnerRoute>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub codex: Option<RunnerRoute>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agy: Option<RunnerRoute>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub opencode: Option<RunnerRoute>,
}

impl RunnersConfig {
    pub fn override_for(&self, p: HarnessProvider) -> Option<RunnerRoute> {
        match p {
            HarnessProvider::Claude => self.claude,
            HarnessProvider::Codex => self.codex,
            HarnessProvider::Agy => self.agy,
            HarnessProvider::Opencode => self.opencode,
        }
    }

    pub fn override_mut(&mut self, p: HarnessProvider) -> &mut Option<RunnerRoute> {
        match p {
            HarnessProvider::Claude => &mut self.claude,
            HarnessProvider::Codex => &mut self.codex,
            HarnessProvider::Agy => &mut self.agy,
            HarnessProvider::Opencode => &mut self.opencode,
        }
    }
}

/// Per-provider defaults under `[harnesses.<provider>]`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HarnessProfile {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<ModelId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission: Option<PermissionMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace: Option<WorkspaceStrategy>,
}

impl HarnessProfile {
    pub fn is_empty(&self) -> bool {
        self.binary.is_none()
            && self.model.is_none()
            && self.reasoning.is_none()
            && self.account.is_none()
            && self.permission.is_none()
            && self.workspace.is_none()
    }
}

/// `[harnesses]` table of `config.toml`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HarnessesConfig {
    #[serde(default, skip_serializing_if = "HarnessProfile::is_empty")]
    pub claude: HarnessProfile,
    #[serde(default, skip_serializing_if = "HarnessProfile::is_empty")]
    pub codex: HarnessProfile,
    #[serde(default, skip_serializing_if = "HarnessProfile::is_empty")]
    pub agy: HarnessProfile,
    #[serde(default, skip_serializing_if = "HarnessProfile::is_empty")]
    pub opencode: HarnessProfile,
}

impl HarnessesConfig {
    pub fn profile(&self, p: HarnessProvider) -> &HarnessProfile {
        match p {
            HarnessProvider::Claude => &self.claude,
            HarnessProvider::Codex => &self.codex,
            HarnessProvider::Agy => &self.agy,
            HarnessProvider::Opencode => &self.opencode,
        }
    }

    pub fn profile_mut(&mut self, p: HarnessProvider) -> &mut HarnessProfile {
        match p {
            HarnessProvider::Claude => &mut self.claude,
            HarnessProvider::Codex => &mut self.codex,
            HarnessProvider::Agy => &mut self.agy,
            HarnessProvider::Opencode => &mut self.opencode,
        }
    }

    pub fn for_provider_id(&self, provider: &ProviderId) -> Option<&HarnessProfile> {
        let clean = RunnerKind::strip_provider_prefix(provider.as_str())
            .map_or_else(|| provider.as_str(), |(_, rest)| rest);
        HarnessProvider::parse_slot(clean).map(|slot| self.profile(slot))
    }
}

pub const DEFAULT_HUB_OWNER_SEAT: &str = "postmaster";
pub const DEFAULT_MAIL_RECONNECT_GRACE_MS: u64 = 15_000;
pub const MAX_MAIL_RECONNECT_GRACE_MS: u64 = 86_400_000;
pub const DEFAULT_MAIL_DEFER_BACKOFF_MS: u64 = 30_000;
pub const MAX_MAIL_DEFER_BACKOFF_MS: u64 = 3_600_000;
pub const DEFAULT_MAIL_MAX_DEFER_TRIES: u32 = 8;
pub const MAX_MAIL_MAX_DEFER_TRIES: u32 = 100;

fn default_hub_owner_seat() -> SeatName {
    SeatName::parse(DEFAULT_HUB_OWNER_SEAT).expect("valid default hub_owner_seat")
}

const fn default_reconnect_grace_ms() -> u64 {
    DEFAULT_MAIL_RECONNECT_GRACE_MS
}

const fn default_defer_backoff_ms() -> u64 {
    DEFAULT_MAIL_DEFER_BACKOFF_MS
}

const fn default_max_defer_tries() -> u32 {
    DEFAULT_MAIL_MAX_DEFER_TRIES
}

const fn is_default_defer_backoff_ms(v: &u64) -> bool {
    *v == DEFAULT_MAIL_DEFER_BACKOFF_MS
}

const fn is_default_max_defer_tries(v: &u32) -> bool {
    *v == DEFAULT_MAIL_MAX_DEFER_TRIES
}

/// `[mail]` section of `config.toml`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct MailConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mirror_dir: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drop_dir: Option<PathBuf>,
    #[serde(default)]
    pub export_enabled: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub require_canary: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub couriers_dir: Option<PathBuf>,
    #[serde(default = "default_hub_owner_seat")]
    pub hub_owner_seat: SeatName,
    #[serde(default = "default_reconnect_grace_ms")]
    pub reconnect_grace_ms: u64,
    #[serde(
        default = "default_defer_backoff_ms",
        skip_serializing_if = "is_default_defer_backoff_ms"
    )]
    pub defer_backoff_ms: u64,
    #[serde(
        default = "default_max_defer_tries",
        skip_serializing_if = "is_default_max_defer_tries"
    )]
    pub max_defer_tries: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub toast_cmd: Option<String>,
}

impl Default for MailConfig {
    fn default() -> Self {
        Self {
            mirror_dir: None,
            drop_dir: None,
            export_enabled: false,
            require_canary: false,
            couriers_dir: None,
            hub_owner_seat: default_hub_owner_seat(),
            reconnect_grace_ms: DEFAULT_MAIL_RECONNECT_GRACE_MS,
            defer_backoff_ms: DEFAULT_MAIL_DEFER_BACKOFF_MS,
            max_defer_tries: DEFAULT_MAIL_MAX_DEFER_TRIES,
            toast_cmd: None,
        }
    }
}

/// Top-level operator configuration persisted in `StreamId::Config` and `~/.config/rex-wave/config.toml`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RexConfig {
    #[serde(default)]
    pub runners: RunnersConfig,
    #[serde(default)]
    pub harnesses: HarnessesConfig,
    #[serde(default)]
    pub mail: MailConfig,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SettingFieldKind {
    RunnerRoute { allow_bb: bool },
    Bool,
    Permission,
    Workspace,
    Text,
    Path,
    Number,
}

impl SettingFieldKind {
    /// Computes the next discrete value for toggle/enum fields when cycling in
    /// the Settings UI.
    pub fn next_cycled_value(&self, cur: Option<&str>) -> CycleAction {
        match *self {
            Self::RunnerRoute { allow_bb: true } => match cur {
                None => CycleAction::Set(Some("bb".to_owned())),
                Some("bb") => CycleAction::Set(Some("t3".to_owned())),
                Some("t3") => CycleAction::Set(Some("native".to_owned())),
                _ => CycleAction::Set(None),
            },
            Self::RunnerRoute { allow_bb: false } => match cur {
                None => CycleAction::Set(Some("t3".to_owned())),
                Some("t3") => CycleAction::Set(Some("native".to_owned())),
                _ => CycleAction::Set(None),
            },
            Self::Bool => match cur {
                Some("true") => CycleAction::Set(Some("false".to_owned())),
                _ => CycleAction::Set(Some("true".to_owned())),
            },
            Self::Permission => match cur {
                None => CycleAction::Set(Some("accept-edits".to_owned())),
                Some("accept-edits") => CycleAction::Set(Some("auto".to_owned())),
                Some("auto") => CycleAction::Set(Some("full".to_owned())),
                _ => CycleAction::Set(None),
            },
            Self::Workspace => match cur {
                None => CycleAction::Set(Some("project-default".to_owned())),
                Some("project-default") => CycleAction::Set(Some("managed-worktree".to_owned())),
                _ => CycleAction::Set(None),
            },
            Self::Text | Self::Path | Self::Number => CycleAction::NeedsTextInput,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct SettingFieldSpec {
    pub section: &'static str,
    pub key: &'static str,
    pub label: &'static str,
    pub kind: SettingFieldKind,
    pub hint: &'static str,
    pub restart_only: bool,
}

type ConfigGetter = fn(&RexConfig) -> Option<String>;
type ConfigSetter = fn(&mut RexConfig, &'static str, Option<&str>) -> Result<(), InvalidId>;

struct ConfigKeyEntry {
    spec: SettingFieldSpec,
    get: ConfigGetter,
    set: ConfigSetter,
}

fn non_empty_trimmed(raw: Option<&str>) -> Option<&str> {
    raw.map(str::trim).filter(|s| !s.is_empty())
}

fn parse_opt_path(what: &str, raw: Option<&str>) -> Result<Option<PathBuf>, InvalidId> {
    non_empty_trimmed(raw)
        .map(|s| validate_config_path(what, std::path::Path::new(s)))
        .transpose()
}

fn parse_opt_printable(
    what: &str,
    raw: Option<&str>,
    max_bytes: usize,
) -> Result<Option<String>, InvalidId> {
    non_empty_trimmed(raw)
        .map(|s| validate_printable(what, s, max_bytes))
        .transpose()
}

fn format_permission(mode: PermissionMode) -> String {
    match mode {
        PermissionMode::AcceptEdits => "accept-edits".to_owned(),
        PermissionMode::Auto => "auto".to_owned(),
        PermissionMode::Full => "full".to_owned(),
    }
}

fn parse_opt_permission(
    what: &str,
    raw: Option<&str>,
) -> Result<Option<PermissionMode>, InvalidId> {
    match non_empty_trimmed(raw) {
        None => Ok(None),
        Some(s) if s.eq_ignore_ascii_case("default") => Ok(None),
        Some(s) => crate::parse_enum(what, s).map(Some).map_err(|_| InvalidId {
            what: what.into(),
            reason: "expected default, accept-edits, auto, or full".into(),
        }),
    }
}

fn parse_opt_workspace(
    what: &str,
    raw: Option<&str>,
) -> Result<Option<WorkspaceStrategy>, InvalidId> {
    match non_empty_trimmed(raw) {
        None => Ok(None),
        Some(s) if s.eq_ignore_ascii_case("default") => Ok(None),
        Some(s) => crate::parse_enum(what, s).map(Some).map_err(|_| InvalidId {
            what: what.into(),
            reason: "expected default, project-default, or managed-worktree".into(),
        }),
    }
}

macro_rules! define_config_registry {
    (
        before: [$((
            $b_sec:expr, $b_key:expr, $b_label:expr, $b_kind:expr, $b_hint:expr,
            $b_restart:expr, $b_get:expr, $b_set:expr
        )),* $(,)?],
        harnesses: [$((
            $h_sec:literal, $h_slug:literal, $h_slot:ident, $h_model_hint:literal, $h_reasoning_hint:literal
        )),* $(,)?],
        after: [$((
            $a_sec:expr, $a_key:expr, $a_label:expr, $a_kind:expr, $a_hint:expr,
            $a_restart:expr, $a_get:expr, $a_set:expr
        )),* $(,)?]
    ) => {
        pub static SETTINGS_FIELDS: &[SettingFieldSpec] = &[
            $(
                SettingFieldSpec {
                    section: $b_sec,
                    key: $b_key,
                    label: $b_label,
                    kind: $b_kind,
                    hint: $b_hint,
                    restart_only: $b_restart,
                },
            )*
            $(
                SettingFieldSpec {
                    section: $h_sec,
                    key: concat!("harnesses.", $h_slug, ".binary"),
                    label: "Binary path",
                    kind: SettingFieldKind::Text,
                    hint: "executable name or path",
                    restart_only: false,
                },
                SettingFieldSpec {
                    section: $h_sec,
                    key: concat!("harnesses.", $h_slug, ".model"),
                    label: "Default model",
                    kind: SettingFieldKind::Text,
                    hint: $h_model_hint,
                    restart_only: false,
                },
                SettingFieldSpec {
                    section: $h_sec,
                    key: concat!("harnesses.", $h_slug, ".reasoning"),
                    label: "Reasoning effort",
                    kind: SettingFieldKind::Text,
                    hint: $h_reasoning_hint,
                    restart_only: false,
                },
                SettingFieldSpec {
                    section: $h_sec,
                    key: concat!("harnesses.", $h_slug, ".account"),
                    label: "Billing account",
                    kind: SettingFieldKind::Text,
                    hint: "optional profile name",
                    restart_only: false,
                },
                SettingFieldSpec {
                    section: $h_sec,
                    key: concat!("harnesses.", $h_slug, ".permission"),
                    label: "Permission mode",
                    kind: SettingFieldKind::Permission,
                    hint: "default | accept-edits | auto | full",
                    restart_only: false,
                },
                SettingFieldSpec {
                    section: $h_sec,
                    key: concat!("harnesses.", $h_slug, ".workspace"),
                    label: "Workspace mode",
                    kind: SettingFieldKind::Workspace,
                    hint: "default | project-default | managed-worktree",
                    restart_only: false,
                },
            )*
            $(
                SettingFieldSpec {
                    section: $a_sec,
                    key: $a_key,
                    label: $a_label,
                    kind: $a_kind,
                    hint: $a_hint,
                    restart_only: $a_restart,
                },
            )*
        ];

        static CONFIG_ENTRIES: &[ConfigKeyEntry] = &[
            $(
                ConfigKeyEntry {
                    spec: SettingFieldSpec {
                        section: $b_sec,
                        key: $b_key,
                        label: $b_label,
                        kind: $b_kind,
                        hint: $b_hint,
                        restart_only: $b_restart,
                    },
                    get: $b_get,
                    set: $b_set,
                },
            )*
            $(
                ConfigKeyEntry {
                    spec: SettingFieldSpec {
                        section: $h_sec,
                        key: concat!("harnesses.", $h_slug, ".binary"),
                        label: "Binary path",
                        kind: SettingFieldKind::Text,
                        hint: "executable name or path",
                        restart_only: false,
                    },
                    get: |c| c.harnesses.profile(HarnessProvider::$h_slot).binary.clone(),
                    set: |c, k, v| {
                        c.harnesses.profile_mut(HarnessProvider::$h_slot).binary =
                            parse_opt_printable(k, v, 512)?;
                        Ok(())
                    },
                },
                ConfigKeyEntry {
                    spec: SettingFieldSpec {
                        section: $h_sec,
                        key: concat!("harnesses.", $h_slug, ".model"),
                        label: "Default model",
                        kind: SettingFieldKind::Text,
                        hint: $h_model_hint,
                        restart_only: false,
                    },
                    get: |c| {
                        c.harnesses
                            .profile(HarnessProvider::$h_slot)
                            .model
                            .as_ref()
                            .map(ToString::to_string)
                    },
                    set: |c, _k, v| {
                        c.harnesses.profile_mut(HarnessProvider::$h_slot).model =
                            non_empty_trimmed(v).map(ModelId::parse).transpose()?;
                        Ok(())
                    },
                },
                ConfigKeyEntry {
                    spec: SettingFieldSpec {
                        section: $h_sec,
                        key: concat!("harnesses.", $h_slug, ".reasoning"),
                        label: "Reasoning effort",
                        kind: SettingFieldKind::Text,
                        hint: $h_reasoning_hint,
                        restart_only: false,
                    },
                    get: |c| c.harnesses.profile(HarnessProvider::$h_slot).reasoning.clone(),
                    set: |c, k, v| {
                        c.harnesses.profile_mut(HarnessProvider::$h_slot).reasoning =
                            non_empty_trimmed(v)
                                .map(|s| validate_reasoning(k, s))
                                .transpose()?;
                        Ok(())
                    },
                },
                ConfigKeyEntry {
                    spec: SettingFieldSpec {
                        section: $h_sec,
                        key: concat!("harnesses.", $h_slug, ".account"),
                        label: "Billing account",
                        kind: SettingFieldKind::Text,
                        hint: "optional profile name",
                        restart_only: false,
                    },
                    get: |c| c.harnesses.profile(HarnessProvider::$h_slot).account.clone(),
                    set: |c, k, v| {
                        c.harnesses.profile_mut(HarnessProvider::$h_slot).account =
                            parse_opt_printable(k, v, 128)?;
                        Ok(())
                    },
                },
                ConfigKeyEntry {
                    spec: SettingFieldSpec {
                        section: $h_sec,
                        key: concat!("harnesses.", $h_slug, ".permission"),
                        label: "Permission mode",
                        kind: SettingFieldKind::Permission,
                        hint: "default | accept-edits | auto | full",
                        restart_only: false,
                    },
                    get: |c| {
                        c.harnesses
                            .profile(HarnessProvider::$h_slot)
                            .permission
                            .map(format_permission)
                    },
                    set: |c, k, v| {
                        c.harnesses.profile_mut(HarnessProvider::$h_slot).permission =
                            parse_opt_permission(k, v)?;
                        Ok(())
                    },
                },
                ConfigKeyEntry {
                    spec: SettingFieldSpec {
                        section: $h_sec,
                        key: concat!("harnesses.", $h_slug, ".workspace"),
                        label: "Workspace mode",
                        kind: SettingFieldKind::Workspace,
                        hint: "default | project-default | managed-worktree",
                        restart_only: false,
                    },
                    get: |c| {
                        c.harnesses
                            .profile(HarnessProvider::$h_slot)
                            .workspace
                            .map(|w| w.as_str().to_owned())
                    },
                    set: |c, k, v| {
                        c.harnesses.profile_mut(HarnessProvider::$h_slot).workspace =
                            parse_opt_workspace(k, v)?;
                        Ok(())
                    },
                },
            )*
            $(
                ConfigKeyEntry {
                    spec: SettingFieldSpec {
                        section: $a_sec,
                        key: $a_key,
                        label: $a_label,
                        kind: $a_kind,
                        hint: $a_hint,
                        restart_only: $a_restart,
                    },
                    get: $a_get,
                    set: $a_set,
                },
            )*
        ];
    };
}

define_config_registry! {
    before: [
        (
            "Runners", "runners.default_runner", "Default runner",
            SettingFieldKind::RunnerRoute { allow_bb: true }, "auto | bb | t3 | native", false,
            |c| c.runners.default_runner.map(|r| r.as_str().to_owned()),
            |c, k, v| { c.runners.default_runner = parse_runner_route_opt(k, v, true)?; Ok(()) }
        ),
        (
            "Runners", "runners.claude", "Claude route",
            SettingFieldKind::RunnerRoute { allow_bb: true }, "auto | bb | t3 | native", false,
            |c| c.runners.claude.map(|r| r.as_str().to_owned()),
            |c, k, v| { c.runners.claude = parse_runner_route_opt(k, v, true)?; Ok(()) }
        ),
        (
            "Runners", "runners.codex", "Codex route",
            SettingFieldKind::RunnerRoute { allow_bb: true }, "auto | bb | t3 | native", false,
            |c| c.runners.codex.map(|r| r.as_str().to_owned()),
            |c, k, v| { c.runners.codex = parse_runner_route_opt(k, v, true)?; Ok(()) }
        ),
        (
            "Runners", "runners.agy", "AGY route",
            SettingFieldKind::RunnerRoute { allow_bb: false }, "auto | t3 | native", false,
            |c| c.runners.agy.map(|r| r.as_str().to_owned()),
            |c, k, v| { c.runners.agy = parse_runner_route_opt(k, v, false)?; Ok(()) }
        ),
        (
            "Runners", "runners.opencode", "OpenCode route",
            SettingFieldKind::RunnerRoute { allow_bb: true }, "auto | bb | t3 | native", false,
            |c| c.runners.opencode.map(|r| r.as_str().to_owned()),
            |c, k, v| { c.runners.opencode = parse_runner_route_opt(k, v, true)?; Ok(()) }
        ),
    ],
    harnesses: [
        ("Harness · Claude", "claude", Claude, "e.g. claude-opus-5-5", "low | medium | high | xhigh | max"),
        ("Harness · Codex", "codex", Codex, "e.g. gpt-6.2-codex", "low | medium | high | xhigh"),
        ("Harness · AGY", "agy", Agy, "e.g. gemini-4-neon-xhigh", "low | medium | high | xhigh"),
        ("Harness · OpenCode", "opencode", Opencode, "optional model id", "low | medium | high | xhigh"),
    ],
    after: [
        (
            "Mail & Couriers", "mail.export_enabled", "Markdown export",
            SettingFieldKind::Bool, "true | false", false,
            |c| Some(c.mail.export_enabled.to_string()),
            |c, k, v| { c.mail.export_enabled = parse_bool_str(k, v)?; Ok(()) }
        ),
        (
            "Mail & Couriers", "mail.require_canary", "Require canary",
            SettingFieldKind::Bool, "true | false (gate push-courier binds)", false,
            |c| Some(c.mail.require_canary.to_string()),
            |c, k, v| { c.mail.require_canary = parse_bool_str(k, v)?; Ok(()) }
        ),
        (
            "Mail & Couriers", "mail.mirror_dir", "Mirror directory",
            SettingFieldKind::Path, "guarded by protected-roots", false,
            |c| c.mail.mirror_dir.as_ref().map(|p| p.to_string_lossy().into_owned()),
            |c, k, v| { c.mail.mirror_dir = parse_opt_path(k, v)?; Ok(()) }
        ),
        (
            "Mail & Couriers", "mail.drop_dir", "Drop directory",
            SettingFieldKind::Path, "guarded by protected-roots", false,
            |c| c.mail.drop_dir.as_ref().map(|p| p.to_string_lossy().into_owned()),
            |c, k, v| { c.mail.drop_dir = parse_opt_path(k, v)?; Ok(()) }
        ),
        (
            "Mail & Couriers", "mail.couriers_dir", "Couriers directory",
            SettingFieldKind::Path, "default ~/.config/rex-wave/couriers.d", false,
            |c| c.mail.couriers_dir.as_ref().map(|p| p.to_string_lossy().into_owned()),
            |c, k, v| { c.mail.couriers_dir = parse_opt_path(k, v)?; Ok(()) }
        ),
        (
            "Mail & Couriers", "mail.hub_owner_seat", "Hub owner seat",
            SettingFieldKind::Text, "failure escalation target (e.g. postmaster)", true,
            |c| Some(c.mail.hub_owner_seat.to_string()),
            |c, _k, v| {
                c.mail.hub_owner_seat = match non_empty_trimmed(v) {
                    Some(s) => SeatName::parse(s.strip_prefix('@').unwrap_or(s))?,
                    None => default_hub_owner_seat(),
                };
                Ok(())
            }
        ),
        (
            "Mail & Couriers", "mail.reconnect_grace_ms", "Reconnect grace (ms)",
            SettingFieldKind::Number, "1..=86400000 (default 15000)", true,
            |c| Some(c.mail.reconnect_grace_ms.to_string()),
            |c, k, v| {
                c.mail.reconnect_grace_ms = parse_bounded(
                    k, v, DEFAULT_MAIL_RECONNECT_GRACE_MS, MAX_MAIL_RECONNECT_GRACE_MS,
                    "ms", "expected positive integer milliseconds",
                )?;
                Ok(())
            }
        ),
        (
            "Mail & Couriers", "mail.defer_backoff_ms", "Defer backoff (ms)",
            SettingFieldKind::Number, "1..=3600000 (default 30000)", false,
            |c| Some(c.mail.defer_backoff_ms.to_string()),
            |c, k, v| {
                c.mail.defer_backoff_ms = parse_bounded(
                    k, v, DEFAULT_MAIL_DEFER_BACKOFF_MS, MAX_MAIL_DEFER_BACKOFF_MS,
                    "ms", "expected positive integer milliseconds",
                )?;
                Ok(())
            }
        ),
        (
            "Mail & Couriers", "mail.max_defer_tries", "Max defer tries",
            SettingFieldKind::Number, "1..=100 (default 8)", false,
            |c| Some(c.mail.max_defer_tries.to_string()),
            |c, k, v| {
                c.mail.max_defer_tries = parse_bounded(
                    k, v, DEFAULT_MAIL_MAX_DEFER_TRIES, MAX_MAIL_MAX_DEFER_TRIES,
                    "", "expected positive integer",
                )?;
                Ok(())
            }
        ),
        (
            "Mail & Couriers", "mail.toast_cmd", "Toast command",
            SettingFieldKind::Text, "optional operator notification command", false,
            |c| c.mail.toast_cmd.clone(),
            |c, k, v| { c.mail.toast_cmd = parse_opt_printable(k, v, 1024)?; Ok(()) }
        ),
    ]
}

fn validate_printable(what: &str, raw: &str, max_bytes: usize) -> Result<String, InvalidId> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > max_bytes || trimmed.chars().any(char::is_control) {
        return Err(InvalidId {
            what: what.into(),
            reason: format!("must be 1..={max_bytes} printable non-control bytes"),
        });
    }
    Ok(trimmed.to_owned())
}

fn validate_reasoning(what: &str, raw: &str) -> Result<String, InvalidId> {
    let norm = raw.trim().to_ascii_lowercase();
    if norm.is_empty()
        || norm.len() > 32
        || norm.starts_with('-')
        || !norm
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_'))
    {
        return Err(InvalidId {
            what: what.into(),
            reason: "must be 1..=32 [a-z0-9_-] chars (e.g. low, medium, high, xhigh, max)".into(),
        });
    }
    Ok(norm)
}

fn validate_config_path(what: &str, p: &std::path::Path) -> Result<PathBuf, InvalidId> {
    let Some(raw) = p.to_str() else {
        return Err(InvalidId {
            what: what.into(),
            reason: "path must be valid UTF-8".into(),
        });
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 1024 || trimmed.chars().any(char::is_control) {
        return Err(InvalidId {
            what: what.into(),
            reason: "path must be 1..=1024 printable chars".into(),
        });
    }
    let is_tilde = trimmed == "~" || trimmed.starts_with("~/");
    if !trimmed.starts_with('/') && !is_tilde {
        return Err(InvalidId {
            what: what.into(),
            reason: format!("path `{trimmed}` must be absolute (`/…`) or home-relative (`~/…`)"),
        });
    }
    let mut out = PathBuf::new();
    for comp in std::path::Path::new(trimmed).components() {
        match comp {
            std::path::Component::ParentDir => {
                return Err(InvalidId {
                    what: what.into(),
                    reason: format!("path `{trimmed}` must not contain `..`"),
                });
            }
            std::path::Component::CurDir => {}
            std::path::Component::RootDir
            | std::path::Component::Prefix(_)
            | std::path::Component::Normal(_) => {
                out.push(comp.as_os_str());
            }
        }
    }
    if out.as_os_str().is_empty() {
        return Err(InvalidId {
            what: what.into(),
            reason: format!("path `{trimmed}` must not be empty or `.`"),
        });
    }
    Ok(out)
}

/// Returns `true` when changing `key` requires restarting the daemon for live reactors to adopt it.
pub fn is_restart_only_config_key(key: &str) -> bool {
    canonicalize_config_key(key)
        .ok()
        .and_then(|canon| SETTINGS_FIELDS.iter().find(|f| f.key == canon))
        .is_some_and(|f| f.restart_only)
}

fn parse_runner_route_opt(
    what: &str,
    raw: Option<&str>,
    allow_bb: bool,
) -> Result<Option<RunnerRoute>, InvalidId> {
    let Some(s) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    if s.eq_ignore_ascii_case("auto") || s.eq_ignore_ascii_case("default") {
        return Ok(None);
    }
    let route: RunnerRoute = crate::parse_enum(what, s).map_err(|_| InvalidId {
        what: what.into(),
        reason: if allow_bb {
            "expected auto, bb, t3, or native".into()
        } else {
            "expected auto, t3, or native".into()
        },
    })?;
    if !allow_bb && route == RunnerRoute::Bb {
        return Err(InvalidId {
            what: what.into(),
            reason: "provider 'agy' ('antigravity') cannot route through 'bb'; choose auto, t3, or native".into(),
        });
    }
    Ok(Some(route))
}

fn parse_bool_str(what: &str, raw: Option<&str>) -> Result<bool, InvalidId> {
    let Some(s) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(false);
    };
    match s.to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" => Ok(false),
        _ => Err(InvalidId {
            what: what.into(),
            reason: "expected true or false".into(),
        }),
    }
}

/// Result of attempting to cycle a setting key in the Settings UI.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CycleAction {
    /// Apply the next discrete value (`None` clears to `"auto"` / `"default"`).
    Set(Option<String>),
    /// This key is free-form (text, path, or number) and requires interactive text input.
    NeedsTextInput,
}

fn validate_bounded<T>(what: &str, value: T, max: T, unit: &str) -> Result<(), InvalidId>
where
    T: Copy + Default + PartialOrd + std::fmt::Display,
{
    if value <= T::default() || value > max {
        let suffix = if unit.is_empty() {
            String::new()
        } else {
            format!(" {unit}")
        };
        return Err(InvalidId {
            what: what.into(),
            reason: format!("must be in 1..={max}{suffix} (got {value})"),
        });
    }
    Ok(())
}

fn parse_bounded<T>(
    what: &str,
    raw: Option<&str>,
    default: T,
    max: T,
    unit: &str,
    expected: &str,
) -> Result<T, InvalidId>
where
    T: Copy + Default + PartialOrd + std::fmt::Display + std::str::FromStr,
{
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        Some(s) => {
            let parsed = s.parse::<T>().map_err(|_| InvalidId {
                what: what.into(),
                reason: expected.into(),
            })?;
            validate_bounded(what, parsed, max, unit)?;
            Ok(parsed)
        }
        None => Ok(default),
    }
}

/// Resolves canonical key spelling (normalizing `runners.antigravity` -> `runners.agy`,
/// `harnesses.claudeagent.*` -> `harnesses.claude.*`, etc.).
pub fn canonicalize_config_key(raw: &str) -> Result<&'static str, InvalidId> {
    let norm = raw.trim().to_ascii_lowercase();
    let mapped = if norm == "runners.default" {
        "runners.default_runner".to_owned()
    } else if let Some(slot_str) = norm.strip_prefix("runners.")
        && let Some(slot) = HarnessProvider::parse_slot(slot_str)
    {
        format!("runners.{}", slot.slug())
    } else if let Some(rest) = norm.strip_prefix("harnesses.")
        && let Some((slot_str, field)) = rest.split_once('.')
        && let Some(slot) = HarnessProvider::parse_slot(slot_str)
    {
        format!("harnesses.{}.{field}", slot.slug())
    } else {
        norm
    };
    SETTINGS_FIELDS
        .iter()
        .find(|f| f.key == mapped)
        .map(|f| f.key)
        .ok_or_else(|| canonical_key_err(raw.trim()))
}

fn lookup_config_entry(key: &str) -> Result<&'static ConfigKeyEntry, InvalidId> {
    let canon = canonicalize_config_key(key)?;
    Ok(CONFIG_ENTRIES
        .iter()
        .find(|entry| entry.spec.key == canon)
        .expect("canonicalize_config_key matched SETTINGS_FIELDS"))
}

impl RexConfig {
    /// Validates all fields and cross-field rules on a loaded or mutated [`RexConfig`].
    pub fn validate(&self) -> Result<(), InvalidId> {
        if self.runners.agy == Some(RunnerRoute::Bb) {
            return Err(InvalidId {
                what: "runners.agy".into(),
                reason:
                    "provider 'agy' ('antigravity') cannot route through 'bb'; choose t3 or native"
                        .into(),
            });
        }
        for p in HarnessProvider::ALL {
            let prof = self.harnesses.profile(p);
            let slug = p.slug();
            if let Some(ref bin) = prof.binary {
                validate_printable(&format!("harnesses.{slug}.binary"), bin, 512)?;
            }
            if let Some(ref r) = prof.reasoning {
                validate_reasoning(&format!("harnesses.{slug}.reasoning"), r)?;
            }
            if let Some(ref acct) = prof.account {
                validate_printable(&format!("harnesses.{slug}.account"), acct, 128)?;
            }
        }
        if let Some(ref p) = self.mail.mirror_dir {
            validate_config_path("mail.mirror_dir", p)?;
        }
        if let Some(ref p) = self.mail.drop_dir {
            validate_config_path("mail.drop_dir", p)?;
        }
        if let Some(ref p) = self.mail.couriers_dir {
            validate_config_path("mail.couriers_dir", p)?;
        }
        validate_bounded(
            "mail.reconnect_grace_ms",
            self.mail.reconnect_grace_ms,
            MAX_MAIL_RECONNECT_GRACE_MS,
            "ms",
        )?;
        validate_bounded(
            "mail.defer_backoff_ms",
            self.mail.defer_backoff_ms,
            MAX_MAIL_DEFER_BACKOFF_MS,
            "ms",
        )?;
        validate_bounded(
            "mail.max_defer_tries",
            self.mail.max_defer_tries,
            MAX_MAIL_MAX_DEFER_TRIES,
            "",
        )?;
        if let Some(ref cmd) = self.mail.toast_cmd {
            validate_printable("mail.toast_cmd", cmd, 1024)?;
        }
        Ok(())
    }

    /// Reads one dotted configuration key (`None` when an optional field is unset).
    pub fn get_key(&self, key: &str) -> Result<Option<String>, InvalidId> {
        let entry = lookup_config_entry(key)?;
        Ok((entry.get)(self))
    }

    /// Mutates one dotted configuration key (`value: None` or `Some("")` resets/clears to default).
    pub fn set_key(
        &mut self,
        key: &str,
        value: Option<&str>,
    ) -> Result<(&'static str, Option<String>), InvalidId> {
        let entry = lookup_config_entry(key)?;
        (entry.set)(self, entry.spec.key, value)?;
        self.validate()?;
        Ok((entry.spec.key, (entry.get)(self)))
    }

    /// Returns [`CycleAction::Set`] with the next discrete value when `key` is an enum or boolean
    /// field, or [`CycleAction::NeedsTextInput`] when `key` requires free-form text input.
    pub fn next_cycled_value(&self, key: &str) -> Result<CycleAction, InvalidId> {
        let entry = lookup_config_entry(key)?;
        let cur = (entry.get)(self);
        Ok(entry.spec.kind.next_cycled_value(cur.as_deref()))
    }
}

/// Live health badge for one runner backend in `ConfigSnapshot`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RunnerHealthStatus {
    pub runner: RunnerRoute,
    pub configured: bool,
    pub healthy: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

/// Live health and ring counters for one `couriers.d/` output adapter in `ConfigSnapshot`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct CourierHealthStatus {
    pub name: String,
    pub executable: bool,
    pub rung: u64,
    pub unknown: u64,
    pub refused: u64,
    pub degraded: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ConfigShow {}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ConfigGet {
    pub key: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ConfigSet {
    pub key: String,
    /// New string value; `None` or `""` resets/clears the key to its default.
    #[serde(default)]
    pub value: Option<String>,
    #[serde(default)]
    pub idem: Option<IdemKey>,
}

/// Internal daemon startup command recording an externally edited `config.toml` into `StreamId::Config`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ConfigSyncFile {
    pub config: RexConfig,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ConfigValueView {
    pub head: Seq,
    pub key: String,
    pub value: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ConfigSnapshot {
    pub head: Seq,
    pub config: RexConfig,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_path: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_default_runner: Option<RunnerRoute>,
    #[serde(default)]
    pub runners_health: Vec<RunnerHealthStatus>,
    #[serde(default)]
    pub couriers_health: Vec<CourierHealthStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub persist_error: Option<String>,
    #[serde(default)]
    pub mail_failures: Vec<crate::mail::MailDeliveryFailure>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ConfigEvent {
    Updated {
        key: String,
        value: Option<String>,
        config: Box<RexConfig>,
    },
    SyncedFromFile {
        config: Box<RexConfig>,
    },
}

impl ConfigEvent {
    pub fn config(&self) -> &RexConfig {
        match self {
            ConfigEvent::Updated { config, .. } | ConfigEvent::SyncedFromFile { config } => config,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dotted_keys_round_trip_and_reject_invalid_agy_bb_or_parent_traversal() {
        let mut cfg = RexConfig::default();
        assert_eq!(cfg.get_key("runners.default_runner").unwrap(), None);

        cfg.set_key("runners.default_runner", Some("t3")).unwrap();
        assert_eq!(
            cfg.get_key("runners.default_runner").unwrap(),
            Some("t3".into())
        );

        assert!(
            cfg.set_key("runners.agy", Some("bb")).is_err(),
            "agy must reject bb route"
        );
        cfg.set_key("runners.antigravity", Some("native")).unwrap();
        assert_eq!(cfg.get_key("runners.agy").unwrap(), Some("native".into()));

        cfg.set_key("harnesses.claude.model", Some("claude-opus-5-5"))
            .unwrap();
        cfg.set_key("harnesses.claude.permission", Some("auto"))
            .unwrap();
        cfg.set_key("harnesses.claude.workspace", Some("managed-worktree"))
            .unwrap();
        assert_eq!(
            cfg.get_key("harnesses.claude.model").unwrap(),
            Some("claude-opus-5-5".into())
        );
        assert_eq!(
            cfg.get_key("harnesses.claude.permission").unwrap(),
            Some("auto".into())
        );
        assert_eq!(
            cfg.get_key("harnesses.claude.workspace").unwrap(),
            Some("managed-worktree".into())
        );

        assert!(
            cfg.set_key("mail.mirror_dir", Some("/tmp/../escape"))
                .is_err(),
            "parent traversal must be rejected"
        );
        assert!(
            cfg.set_key("mail.mirror_dir", Some("relative/mirror"))
                .is_err(),
            "relative config paths must be rejected"
        );
        cfg.set_key("mail.mirror_dir", Some("~/mail-mirror"))
            .unwrap();
        assert_eq!(
            cfg.get_key("mail.mirror_dir").unwrap(),
            Some("~/mail-mirror".into())
        );
        assert!(
            cfg.set_key("mail.reconnect_grace_ms", Some("0")).is_err(),
            "zero reconnect_grace_ms must be rejected"
        );
        cfg.set_key("mail.export_enabled", Some("true")).unwrap();
        assert_eq!(
            cfg.get_key("mail.export_enabled").unwrap(),
            Some("true".into())
        );

        // Clearing optional and scalar fields restores defaults cleanly.
        cfg.set_key("harnesses.claude.model", None).unwrap();
        assert_eq!(cfg.get_key("harnesses.claude.model").unwrap(), None);
        cfg.set_key("mail.reconnect_grace_ms", None).unwrap();
        assert_eq!(cfg.mail.reconnect_grace_ms, DEFAULT_MAIL_RECONNECT_GRACE_MS);

        // Harness provider aliases work uniformly under both `runners.*` and `harnesses.*`.
        assert_eq!(
            canonicalize_config_key("harnesses.claudeagent.model").unwrap(),
            "harnesses.claude.model"
        );
        assert_eq!(
            canonicalize_config_key("harnesses.antigravity.workspace").unwrap(),
            "harnesses.agy.workspace"
        );
        assert_eq!(
            cfg.next_cycled_value("runners.agy").unwrap(),
            CycleAction::Set(None)
        );
        assert_eq!(
            cfg.next_cycled_value("harnesses.claude.model").unwrap(),
            CycleAction::NeedsTextInput
        );
    }

    #[test]
    fn config_registry_stays_exhaustive_and_aligned_with_settings_fields() {
        assert_eq!(SETTINGS_FIELDS.len(), CONFIG_ENTRIES.len());
        let mut cfg = RexConfig::default();
        for (spec, entry) in SETTINGS_FIELDS.iter().zip(CONFIG_ENTRIES.iter()) {
            assert_eq!(spec.key, entry.spec.key);
            assert_eq!(spec.restart_only, entry.spec.restart_only);
            assert_eq!(canonicalize_config_key(spec.key).unwrap(), spec.key);
            assert_eq!(is_restart_only_config_key(spec.key), spec.restart_only);
            let before = cfg.get_key(spec.key).unwrap();
            let (canon, after) = cfg.set_key(spec.key, None).unwrap();
            assert_eq!(canon, spec.key);
            assert_eq!(after, before);
        }
        assert!(is_restart_only_config_key("mail.reconnect_grace_ms"));
        assert!(is_restart_only_config_key("mail.hub_owner_seat"));
        assert!(!is_restart_only_config_key("runners.default_runner"));
    }
}
