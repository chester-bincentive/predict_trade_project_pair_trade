use std::env;
use std::io;
use std::path::{Path, PathBuf};
use std::process::Stdio;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::time::{Duration, timeout};

const PROTOCOL_VERSION: u64 = 1;
const DECISION_TIMEOUT: Duration = Duration::from_millis(1000);

pub struct StrategyWorker {
    child: Child,
    input: ChildStdin,
    output: BufReader<ChildStdout>,
    next_id: u64,
    project_root: PathBuf,
}

impl StrategyWorker {
    pub async fn start() -> io::Result<Self> {
        let project_root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .ok_or_else(|| io::Error::other("Rust gateway has no project parent"))?
            .to_path_buf();
        let python = strategy_python(&project_root);
        let mut command = Command::new(python);
        command
            .args(["-u", "-m", "pairtrading.strategy_worker"])
            .current_dir(&project_root)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());
        // The strategy process only receives feature snapshots. Do not let
        // unrelated process credentials leak into it through inheritance.
        let safe_env = [
            "PATH",
            "SystemRoot",
            "WINDIR",
            "TEMP",
            "TMP",
            "PAIR_STRATEGY_PYTHON",
        ];
        let inherited = safe_env
            .into_iter()
            .filter_map(|name| env::var_os(name).map(|value| (name, value)))
            .collect::<Vec<_>>();
        command.env_clear();
        for (name, value) in inherited {
            command.env(name, value);
        }
        let mut python_path = vec![project_root.clone()];
        if let Ok(joined) = env::join_paths(python_path.drain(..)) {
            command.env("PYTHONPATH", joined);
        }
        let mut child = command.spawn()?;
        let input = child
            .stdin
            .take()
            .ok_or_else(|| io::Error::other("strategy stdin unavailable"))?;
        let output = child
            .stdout
            .take()
            .ok_or_else(|| io::Error::other("strategy stdout unavailable"))?;
        let mut worker = Self {
            child,
            input,
            output: BufReader::new(output),
            next_id: 1,
            project_root,
        };
        match worker.decide(json!({"history_ready":false})).await {
            Ok(decision) if decision.get("action").and_then(Value::as_str) == Some("NO_TRADE") => {
                Ok(worker)
            }
            Ok(_) => {
                worker.stop().await;
                Err(io::Error::other(
                    "strategy worker warm-up returned an invalid decision",
                ))
            }
            Err(error) => {
                worker.stop().await;
                Err(io::Error::other(format!(
                    "strategy worker warm-up failed: {error}"
                )))
            }
        }
    }

    pub async fn decide(&mut self, features: Value) -> Result<Value, String> {
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1).max(1);
        let request = json!({"version": PROTOCOL_VERSION, "id": id, "features": features});
        let mut bytes = serde_json::to_vec(&request).map_err(|error| error.to_string())?;
        bytes.push(b'\n');
        timeout(DECISION_TIMEOUT, async {
            self.input
                .write_all(&bytes)
                .await
                .map_err(|error| error.to_string())?;
            self.input
                .flush()
                .await
                .map_err(|error| error.to_string())?;
            let mut line = String::new();
            let read = self
                .output
                .read_line(&mut line)
                .await
                .map_err(|error| error.to_string())?;
            if read == 0 {
                return Err(format!(
                    "strategy worker exited (project={})",
                    self.project_root.display()
                ));
            }
            let response: Value = serde_json::from_str(&line)
                .map_err(|error| format!("invalid strategy reply: {error}"))?;
            if response.get("version").and_then(Value::as_u64) != Some(PROTOCOL_VERSION) {
                return Err("strategy protocol version did not match".to_owned());
            }
            if response.get("id").and_then(Value::as_u64) != Some(id) {
                return Err("strategy reply ID did not match request".to_owned());
            }
            if response.get("ok").and_then(Value::as_bool) != Some(true) {
                return Err(format!(
                    "strategy worker rejected feature snapshot: {}",
                    response.get("error").unwrap_or(&Value::Null)
                ));
            }
            let decision = response
                .get("decision")
                .cloned()
                .ok_or_else(|| "strategy reply omitted decision".to_owned())?;
            validate_decision(&decision)?;
            Ok(decision)
        })
        .await
        .map_err(|_| "strategy decision exceeded 1000ms; fail closed".to_owned())?
    }

    pub async fn stop(&mut self) {
        let _ = self.child.kill().await;
        let _ = self.child.wait().await;
    }
}

fn strategy_python(project_root: &Path) -> std::ffi::OsString {
    if let Some(configured) = env::var_os("PAIR_STRATEGY_PYTHON") {
        return configured;
    }
    #[cfg(windows)]
    let candidates = [project_root.join(".venv/Scripts/python.exe")];
    #[cfg(not(windows))]
    let candidates = [project_root.join(".venv/bin/python")];
    candidates
        .into_iter()
        .find(|path| path.is_file())
        .map(PathBuf::into_os_string)
        .unwrap_or_else(|| {
            #[cfg(windows)]
            {
                "python".into()
            }
            #[cfg(not(windows))]
            {
                "python3".into()
            }
        })
}

fn validate_decision(decision: &Value) -> Result<(), String> {
    let action = decision
        .get("action")
        .and_then(Value::as_str)
        .ok_or_else(|| "strategy reply omitted action".to_owned())?;
    match action {
        "NO_TRADE"
            if decision
                .get("direction")
                .is_some_and(|value| !value.is_null()) =>
        {
            Err("NO_TRADE decision must not include a direction".to_owned())
        }
        "NO_TRADE" => Ok(()),
        "BUY"
            if matches!(
                decision.get("direction").and_then(Value::as_str),
                Some("UP" | "DOWN")
            ) =>
        {
            Ok(())
        }
        "BUY" => Err("BUY decision must specify UP or DOWN".to_owned()),
        _ => Err("strategy action must be BUY or NO_TRADE".to_owned()),
    }
}
