#![deny(unsafe_code)]
// Crate dependencies include arc-swap, serde, sha2. See THIRD_PARTY_NOTICES.md.
#[cfg(target_os = "linux")]
fn run() -> Result<(), Box<dyn std::error::Error>> {
    use aios_cgroup::{CgroupQosPair, PsiTriggerWatcher};
    use aios_proto::{AgentQosHook, CpuWeightPolicy, PsiTriggerConfig};
    use std::io::{self, Read, Write};
    use std::path::Path;
    use std::sync::Arc;
    use std::time::Duration;

    let args: Vec<_> = std::env::args().skip(1).collect();
    let [root, interactive, background, stall, window, hold] = args.as_slice() else {
        return Err("usage: aios-psi-preempt <pressure-root> <interactive-cgroup> <background-cgroup> <stall-us> <window-us> <hold-ms>".into());
    };
    let root = Path::new(root);
    let pair = Arc::new(CgroupQosPair::new(
        root,
        Path::new(interactive),
        Path::new(background),
    )?);
    let policy = CpuWeightPolicy::default();
    let watcher = PsiTriggerWatcher::start(
        root,
        PsiTriggerConfig {
            some_stall_us: stall.parse()?,
            window_us: window.parse()?,
            monitor_cpu: true,
            monitor_memory: false,
            monitor_io: false,
        },
        pair.clone(),
        Duration::from_millis(hold.parse()?),
    )?;
    pair.set_cpu_weight("interactive", policy.interactive_weight)?;
    pair.set_cpu_weight("background", policy.background_weight)?;
    println!(
        "{{\"ready\":true,\"interactive_weight\":{},\"background_weight\":{}}}",
        policy.interactive_weight, policy.background_weight
    );
    io::stdout().flush()?;
    let mut stdin = io::stdin().lock();
    let mut buf = [0; 256];
    loop {
        let count = stdin.read(&mut buf)?;
        if count == 0 {
            break;
        }
        for &event in &buf[..count] {
            watcher.note_urgent(event);
        }
    }
    let stats = watcher.stop();
    let mut report = serde_json::to_value(&stats)?;
    report["psi_freeze_ack_timeouts"] = pair.freeze_ack_timeouts().into();
    println!("{report}");
    if let Some(error) = stats.last_error {
        return Err(error.into());
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn run() -> Result<(), Box<dyn std::error::Error>> {
    Err("native PSI triggers require Linux".into())
}

fn main() -> std::process::ExitCode {
    match run() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            std::process::ExitCode::FAILURE
        }
    }
}
