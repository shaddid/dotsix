//! The distributed harness end to end: a server process and two bot
//! processes over quinn on loopback, ending consistent (section 19.2).

use std::process::Command;

#[test]
fn bots_in_other_processes_converge_on_the_server_state() {
    let output = Command::new(env!("CARGO_BIN_EXE_distributed"))
        .args(["run", "--clients", "48", "--seconds", "3"])
        .args([
            "--bot-processes",
            "2",
            "--bot-threads",
            "1",
            "--threads",
            "6",
        ])
        .args(["--endpoints", "2"])
        .output()
        .expect("the harness runs");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}\n{stderr}");
    assert!(stdout.contains("consistency: ok"), "{stdout}\n{stderr}");
    assert!(
        stdout.contains("48 of 48 connected") && stdout.contains("48 snapshots"),
        "{stdout}\n{stderr}"
    );
    assert_eq!(stdout.matches("snapshots sent").count(), 2, "{stdout}");
    assert!(!stdout.contains("protocol errors 1"), "{stdout}");
}
