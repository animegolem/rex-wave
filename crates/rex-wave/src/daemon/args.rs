use rex_wave_api::{Principal, SystemPart};
use rex_wave_t3::{T3AuthSource, T3Config, T3EndpointSource, T3Origin, runtime_file_path};
use rex_wave_transport::PeerUidPolicy;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

pub const DEFAULT_BB_URL: &str = "ws://127.0.0.1:38886/api/v1/plugins/rex-wave/http/bridge";
pub const DEFAULT_WAKE_BELL_ADDR: &str = "127.0.0.1:7781";

#[derive(
    clap::ValueEnum, Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "lowercase")]
pub enum RunnerMode {
    Bb,
    T3,
    Both,
    Acp,
    Claude,
    Codex,
    Native,
    None,
}

impl RunnerMode {
    pub const fn as_cli_str(self) -> &'static str {
        match self {
            Self::Bb => "bb",
            Self::T3 => "t3",
            Self::Both => "both",
            Self::Acp => "acp",
            Self::Claude => "claude",
            Self::Codex => "codex",
            Self::Native => "native",
            Self::None => "none",
        }
    }
}

// Keep clap out of the transport library.
fn peer_uid_policy_parser() -> impl clap::builder::TypedValueParser<Value = PeerUidPolicy> {
    use clap::builder::{EnumValueParser, TypedValueParser};
    #[derive(Clone, clap::ValueEnum)]
    enum Policy {
        All,
        TuiOnly,
        Disabled,
    }
    EnumValueParser::<Policy>::new().map(|value| match value {
        Policy::All => PeerUidPolicy::All,
        Policy::TuiOnly => PeerUidPolicy::TuiOnly,
        Policy::Disabled => PeerUidPolicy::Disabled,
    })
}

#[derive(clap::Args, Debug, Clone)]
pub struct DaemonArgs {
    /// Journal path (default: `<socket_dir>/journal.sqlite3`).
    #[arg(long)]
    pub journal: Option<PathBuf>,
    /// Operator configuration file path (default: `$XDG_CONFIG_HOME/rex-wave/config.toml`, `<state_dir>/config.toml` under `--socket`, or `~/.config/rex-wave/config.toml`; pass `--config ""` to disable file sync).
    #[arg(long)]
    pub config: Option<PathBuf>,
    /// Non-production mail sandbox root (default: `<socket_dir>/mail-sandbox`, auto-initialized with `.rex-wave-sandbox` when omitted).
    #[arg(long)]
    pub mail_sandbox: Option<PathBuf>,
    /// BB plugin bridge WebSocket URL.
    #[arg(long, env = "REX_WAVE_BB_URL", default_value = DEFAULT_BB_URL)]
    pub bb_url: String,
    /// BB plugin bridge bearer token.
    #[arg(long, env = "REX_WAVE_BB_TOKEN", default_value = "")]
    pub bb_token: String,
    /// Worker host runner backend. Use `none` to disable all runner bridges and hosts.
    /// Defaults to `both` when T3 is configured or a local T3 runtime exists, otherwise `bb`.
    /// Other modes also register native runners (`acp:*`, `claude:*`, `codex:*`).
    #[arg(long, env = "REX_WAVE_RUNNER", value_enum)]
    pub runner: Option<RunnerMode>,
    /// T3 Code base directory (default: `~/.t3`).
    #[arg(long, env = "REX_WAVE_T3_HOME")]
    pub t3_home: Option<PathBuf>,
    /// Explicit T3 Code HTTP/WS origin (overrides `<t3-home>/userdata/server-runtime.json`).
    #[arg(long, env = "REX_WAVE_T3_URL")]
    pub t3_url: Option<String>,
    /// Explicit T3 Code bearer token (overrides `t3 auth session issue`).
    #[arg(long, env = "REX_WAVE_T3_TOKEN")]
    pub t3_token: Option<String>,
    /// Operator seat name bound to peer-UID sessions and unauthenticated loopback HTTP.
    #[arg(long, env = "REX_WAVE_OPERATOR", default_value = "owner")]
    pub operator: String,
    /// Tokenless operator login. `tui-only` trusts a self-reported client label.
    /// Use `disabled` to require a token for every client. Defaults to `all`
    /// unless house.json sets peer_uid_tui_only.
    #[arg(long, env = "REX_WAVE_PEER_UID_POLICY", value_parser = peer_uid_policy_parser())]
    pub peer_uid_policy: Option<PeerUidPolicy>,
    /// Local machine identifier stamped on presence bindings (`OneMachineRings`).
    #[arg(long, env = "REX_WAVE_MACHINE_ID")]
    pub machine_id: Option<String>,
    /// Loopback HTTP listener for `wake-bell` `/sink` delivery (default: `127.0.0.1:7781`, falling back to `127.0.0.1:0` when busy).
    #[arg(long, env = "REX_WAVE_WAKE_BELL")]
    pub wake_bell: Option<SocketAddr>,
    /// Optional loopback HTTP/1.1 + SSE API listener (`127.0.0.1:<port>` or `[::1]:<port>`).
    /// The `all` policy allows unauthenticated loopback requests as operator.
    /// Other policies require `Authorization: Bearer <token>`.
    #[arg(long)]
    pub http: Option<SocketAddr>,
    /// `MailUnrung` reconnect grace window in milliseconds (tests shorten it).
    #[arg(long, hide = true)]
    pub herald_grace_ms: Option<u64>,
    /// Detach into a background session (`setsid`) and ignore `SIGHUP` (used by `rex-wave tui` auto-start).
    #[arg(long, hide = true)]
    pub detached: bool,
}

pub fn default_t3_home() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .filter(|h| !h.is_empty())
        .map(|h| PathBuf::from(h).join(".t3"))
}

pub fn resolve_runner_mode(args: &DaemonArgs) -> RunnerMode {
    if let Some(mode) = args.runner {
        return mode;
    }
    if args.t3_url.is_some() || args.t3_home.is_some() {
        return RunnerMode::Both;
    }
    if args.bb_url != DEFAULT_BB_URL {
        return RunnerMode::Bb;
    }
    if default_t3_home().is_some_and(|home| runtime_file_path(&home).is_file()) {
        RunnerMode::Both
    } else {
        RunnerMode::Bb
    }
}

pub fn build_t3_config(args: &DaemonArgs, state_dir: &Path) -> Result<T3Config, String> {
    let mut cfg = if let Some(ref url) = args.t3_url {
        let origin = T3Origin::parse(url).map_err(|e| format!("invalid --t3-url: {e}"))?;
        if let Some(ref tok) = args.t3_token {
            let mut c = T3Config::explicit(url, tok.clone())
                .map_err(|e| format!("invalid --t3-url: {e}"))?;
            if let Some(ref home) = args.t3_home {
                c = c.with_t3_home(home.clone());
            }
            c
        } else if let Some(ref home) = args.t3_home {
            let mut c = T3Config::from_home(home.clone());
            c.endpoint = T3EndpointSource::Explicit(origin);
            c
        } else {
            T3Config::explicit(url, "").map_err(|e| format!("invalid --t3-url: {e}"))?
        }
    } else {
        let home = args
            .t3_home
            .clone()
            .or_else(default_t3_home)
            .ok_or_else(|| "cannot resolve ~/.t3; pass --t3-home or --t3-url".to_owned())?;
        let mut c = T3Config::from_home(home);
        if let Some(ref tok) = args.t3_token
            && !tok.is_empty()
        {
            c.auth = T3AuthSource::ExplicitToken(tok.clone());
        }
        c
    };

    cfg = cfg
        .with_state_dir(state_dir.to_path_buf())
        .with_system_principal(Principal::System {
            part: SystemPart::T3Bridge,
        });
    Ok(cfg)
}
