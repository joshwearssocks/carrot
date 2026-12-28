//! End-to-end CLI tests over loopback UDP. Each test allocates its own
//! port pair and temp directory.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const BIN: &str = env!("CARGO_BIN_EXE_carrot-sync");

fn unique_dir(label: &str) -> PathBuf {
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("carrot-sync-{label}-{stamp}"));
    fs::create_dir_all(&dir).expect("create temp dir");
    dir
}

fn ports(base: u16) -> (u16, u16) {
    // Two distinct ephemeral-ish ports per test scenario.
    let seed = (std::process::id() as u16) ^ (Instant::now().elapsed().as_micros() as u16);
    let send = 47_000 + (base % 2000) * 2 + (seed % 2);
    (send, send + 1)
}

fn spawn_recv(dir: &Path, listen_port: u16, peer_port: u16, extra: &[&str]) -> (Child, PathBuf) {
    let out_dir = dir.join("dst");
    let mut command = Command::new(BIN);
    command
        .arg("recv")
        .arg("--peer")
        .arg(format!("127.0.0.1:{peer_port}"))
        .arg("--port")
        .arg(listen_port.to_string())
        .arg("--id")
        .arg("2")
        .arg("--out")
        .arg(&out_dir)
        .args(extra);
    let child = command.spawn().expect("spawn recv");
    (child, out_dir)
}

fn run_send(file: &Path, send_port: u16, peer_port: u16, extra: &[&str]) -> Output {
    Command::new(BIN)
        .arg("send")
        .arg(file)
        .arg("--peer")
        .arg(format!("127.0.0.1:{peer_port}"))
        .arg("--port")
        .arg(send_port.to_string())
        .arg("--id")
        .arg("1")
        .args(extra)
        .output()
        .expect("run send")
}

fn wait_child(child: &mut Child, limit: Duration) -> std::process::ExitStatus {
    let deadline = Instant::now() + limit;
    loop {
        if let Some(status) = child.try_wait().expect("try_wait") {
            return status;
        }
        assert!(Instant::now() < deadline, "child did not finish in time");
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn sample_file(dir: &Path, size: usize) -> PathBuf {
    let path = dir.join("sample.bin");
    let mut data = vec![0u8; size];
    for (index, byte) in data.iter_mut().enumerate() {
        *byte = (index.wrapping_mul(31) ^ (index >> 8)) as u8;
    }
    fs::write(&path, &data).expect("write sample");
    path
}

#[test]
fn happy_path_small_file() {
    let dir = unique_dir("happy-small");
    let source = sample_file(&dir, 12_345);
    let (send_port, recv_port) = ports(1);
    let (mut receiver, out_dir) = spawn_recv(&dir, recv_port, send_port, &["--wait-secs", "30"]);
    std::thread::sleep(Duration::from_millis(150));
    let send = run_send(
        &source,
        send_port,
        recv_port,
        &["--start-timeout-secs", "10"],
    );
    assert!(
        send.status.success(),
        "send failed: {}",
        String::from_utf8_lossy(&send.stderr)
    );
    let send_stdout = String::from_utf8_lossy(&send.stdout);
    assert!(
        send_stdout.contains("RESULT ok"),
        "send summary: {send_stdout}"
    );
    let status = wait_child(&mut receiver, Duration::from_secs(30));
    assert!(status.success(), "recv exit {status}");
    let received = fs::read(out_dir.join("sample.bin")).expect("received file");
    assert_eq!(received, fs::read(&source).unwrap(), "content must match");
    assert!(
        !out_dir.join("sample.bin.part").exists(),
        ".part must be gone"
    );
}

#[test]
fn happy_path_multiwindow_file() {
    // ~16k chunks: several full retry windows, exercising the reliable
    // pipeline end to end (rate cap keeps loopback kernel drops moderate).
    let dir = unique_dir("happy-big");
    let source = sample_file(&dir, 6 * 1024 * 1024);
    let (send_port, recv_port) = ports(2);
    eprintln!("TEST-DEBUG ports {send_port} {recv_port} source {}", source.display());
    let (mut receiver, out_dir) = spawn_recv(&dir, recv_port, send_port, &["--wait-secs", "90"]);
    std::thread::sleep(Duration::from_millis(150));
    let send = run_send(
        &source,
        send_port,
        recv_port,
        &[
            "--start-timeout-secs",
            "10",
            "--rate-megabits-per-sec",
            "300",
        ],
    );
    let send_stdout = String::from_utf8_lossy(&send.stdout).to_string();
    let send_stderr = String::from_utf8_lossy(&send.stderr).to_string();
    assert!(
        send.status.success(),
        "sender failed: stdout={send_stdout} stderr_tail={}",
        send_stderr.lines().rev().take(3).collect::<Vec<_>>().join(" | ")
    );
    let status = wait_child(&mut receiver, Duration::from_secs(120));
    assert!(status.success());
    assert_eq!(
        fs::read(out_dir.join("sample.bin")).unwrap(),
        fs::read(&source).unwrap()
    );
}

#[test]
fn empty_file_transfer() {
    let dir = unique_dir("empty");
    let source = dir.join("sample.bin");
    fs::write(&source, b"").unwrap();
    let (send_port, recv_port) = ports(3);
    let (mut receiver, out_dir) = spawn_recv(&dir, recv_port, send_port, &["--wait-secs", "30"]);
    std::thread::sleep(Duration::from_millis(150));
    let send = run_send(&source, send_port, recv_port, &[]);
    assert!(send.status.success());
    let status = wait_child(&mut receiver, Duration::from_secs(30));
    assert!(status.success());
    assert_eq!(fs::metadata(out_dir.join("sample.bin")).unwrap().len(), 0);
}

#[test]
fn refuses_existing_without_overwrite_and_recovers_with_it() {
    let dir = unique_dir("exists");
    let source = sample_file(&dir, 4096);
    let (send_port, recv_port) = ports(4);
    let (mut receiver, _out_dir) = spawn_recv(&dir, recv_port, send_port, &["--wait-secs", "30"]);
    std::thread::sleep(Duration::from_millis(150));
    let first = run_send(&source, send_port, recv_port, &[]);
    assert!(first.status.success());
    assert!(wait_child(&mut receiver, Duration::from_secs(30)).success());

    // Second run into the same output dir: refusal on both sides.
    let (mut receiver, out_dir) = spawn_recv(&dir, recv_port, send_port, &["--wait-secs", "30"]);
    std::thread::sleep(Duration::from_millis(150));
    let second = run_send(&source, send_port, recv_port, &[]);
    assert_eq!(second.status.code(), Some(4), "sender must report refusal");
    let second_stdout = String::from_utf8_lossy(&second.stdout);
    assert!(
        second_stdout.contains("refused"),
        "summary: {second_stdout}"
    );
    let status = wait_child(&mut receiver, Duration::from_secs(30));
    assert_eq!(status.code(), Some(4), "receiver must exit with refusal");

    // With overwrite both sides succeed again.
    let (mut receiver, _) = spawn_recv(
        &dir,
        recv_port,
        send_port,
        &["--wait-secs", "30", "--overwrite"],
    );
    std::thread::sleep(Duration::from_millis(150));
    let third = run_send(&source, send_port, recv_port, &[]);
    assert!(third.status.success());
    assert!(String::from_utf8_lossy(&third.stdout).contains("RESULT ok"));
    assert!(wait_child(&mut receiver, Duration::from_secs(30)).success());
    assert!(out_dir.join("sample.bin").exists());
}

#[test]
fn refuses_oversize_transfer() {
    let dir = unique_dir("toobig");
    let source = sample_file(&dir, 100_000);
    let (send_port, recv_port) = ports(5);
    let (mut receiver, out_dir) = spawn_recv(
        &dir,
        recv_port,
        send_port,
        &["--wait-secs", "30", "--max-size", "1000"],
    );
    std::thread::sleep(Duration::from_millis(150));
    let send = run_send(&source, send_port, recv_port, &[]);
    assert_eq!(send.status.code(), Some(4));
    assert!(String::from_utf8_lossy(&send.stdout).contains("refused"));
    let status = wait_child(&mut receiver, Duration::from_secs(30));
    assert_eq!(status.code(), Some(4));
    assert!(!out_dir.join("sample.bin").exists());
    assert!(
        !out_dir.join("sample.bin.part").exists(),
        "refusal creates no file"
    );
}

#[test]
fn send_without_receiver_times_out() {
    let dir = unique_dir("norecv");
    let source = sample_file(&dir, 1024);
    let (send_port, recv_port) = ports(6);
    let send = run_send(
        &source,
        send_port,
        recv_port,
        &["--start-timeout-secs", "2"],
    );
    assert_eq!(send.status.code(), Some(3), "timeout exit code");
    let stdout = String::from_utf8_lossy(&send.stdout);
    assert!(stdout.contains("RESULT timeout"), "summary: {stdout}");
}

#[test]
fn receiver_wait_timeout_exits_cleanly() {
    let dir = unique_dir("recvsit");
    let (send_port, recv_port) = ports(7);
    let (mut receiver, _out) = spawn_recv(&dir, recv_port, send_port, &["--wait-secs", "2"]);
    let status = wait_child(&mut receiver, Duration::from_secs(15));
    assert_eq!(status.code(), Some(3));
}

#[test]
fn progress_written_per_second_to_stderr_and_summary_to_stdout() {
    let dir = unique_dir("progress");
    // 2 Mbps for ~1 MB ≈ 4 s: guarantees several one-second updates.
    let source = sample_file(&dir, 1_000_000);
    let (send_port, recv_port) = ports(8);
    let (mut receiver, out_dir) = spawn_recv(&dir, recv_port, send_port, &["--wait-secs", "60"]);
    std::thread::sleep(Duration::from_millis(150));
    let send = run_send(
        &source,
        send_port,
        recv_port,
        &["--rate-megabits-per-sec", "2"],
    );
    assert!(send.status.success());
    assert!(wait_child(&mut receiver, Duration::from_secs(60)).success());

    let stderr = String::from_utf8_lossy(&send.stderr);
    let lines: Vec<&str> = stderr.lines().collect();
    assert!(
        lines.len() >= 3,
        "expected multiple one-second progress lines, got {lines:?}"
    );
    assert!(lines.iter().all(|line| line.starts_with("send ")));
    // stdout carries only the final summary.
    let stdout = String::from_utf8_lossy(&send.stdout);
    assert_eq!(
        stdout.lines().count(),
        1,
        "stdout must be exactly the summary"
    );
    assert!(stdout.starts_with("RESULT ok"));
    assert!(fs::read(out_dir.join("sample.bin")).is_ok());
}

#[test]
fn json_summary_is_machine_readable() {
    let dir = unique_dir("json");
    let source = sample_file(&dir, 8192);
    let (send_port, recv_port) = ports(9);
    let (mut receiver, _out) = spawn_recv(&dir, recv_port, send_port, &["--wait-secs", "30"]);
    std::thread::sleep(Duration::from_millis(150));
    let send = run_send(&source, send_port, recv_port, &["--json"]);
    assert!(send.status.success());
    assert!(wait_child(&mut receiver, Duration::from_secs(30)).success());
    let stdout = String::from_utf8_lossy(&send.stdout);
    let value: serde_lite::Value = serde_lite::parse(&stdout).expect("valid json");
    assert_eq!(value.get("outcome"), Some("ok"));
    assert_eq!(value.get("role"), Some("send"));
    assert_eq!(value.get("file"), Some("sample.bin"));
}

#[test]
fn traversal_names_are_sanitized() {
    let dir = unique_dir("sanitize");
    let nested = dir.join("sub");
    fs::create_dir_all(&nested).unwrap();
    let source = nested.join("payload.bin");
    fs::write(&source, b"nested content").unwrap();
    let (send_port, recv_port) = ports(10);
    // Receiver outputs to a fresh directory; file must land directly inside.
    let out_parent = dir.join("out2");
    let mut receiver = Command::new(BIN)
        .arg("recv")
        .arg("--peer")
        .arg(format!("127.0.0.1:{send_port}"))
        .arg("--port")
        .arg(recv_port.to_string())
        .arg("--id")
        .arg("2")
        .arg("--out")
        .arg(&out_parent)
        .arg("--wait-secs")
        .arg("30")
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_millis(150));
    let send = run_send(&source, send_port, recv_port, &[]);
    assert!(send.status.success());
    assert!(wait_child(&mut receiver, Duration::from_secs(30)).success());
    assert_eq!(
        fs::read(out_parent.join("payload.bin")).unwrap(),
        b"nested content"
    );
    // Nothing escaped the output directory.
    assert!(!dir.join("payload.bin").exists());
}

#[test]
fn foreign_udp_traffic_never_starts_a_transfer() {
    use std::net::UdpSocket;
    let dir = unique_dir("foreign");
    let (send_port, recv_port) = ports(11);
    let (mut receiver, out_dir) = spawn_recv(&dir, recv_port, send_port, &["--wait-secs", "4"]);
    std::thread::sleep(Duration::from_millis(150));
    let probe = UdpSocket::bind("127.0.0.1:0").unwrap();
    probe.connect(format!("127.0.0.1:{recv_port}")).unwrap();
    for chunk in [b"hello world, not carrot".as_slice(), [7u8; 900].as_slice()] {
        let _ = probe.send(chunk);
    }
    let status = wait_child(&mut receiver, Duration::from_secs(20));
    // Receiver times out waiting for a real START; nothing was written.
    assert_eq!(status.code(), Some(3));
    assert!(!out_dir.join("hello").exists());
    assert!(fs::read_dir(&out_dir)
        .map(|mut r| r.next().is_none())
        .unwrap_or(true));
}

/// Minimal JSON reader for the flat summary object (no external deps).
mod serde_lite {
    pub struct Value(String);
    impl Value {
        pub fn get(&self, key: &str) -> Option<&str> {
            let needle = format!("\"{key}\":\"");
            let start = self.0.find(&needle)? + needle.len();
            let rest = &self.0[start..];
            let end = rest.find('"')?;
            Some(&rest[..end])
        }
    }
    pub fn parse(text: &str) -> Result<Value, String> {
        let text = text.trim();
        if text.starts_with('{') && text.ends_with('}') {
            Ok(Value(text.to_string()))
        } else {
            Err(format!("not a json object: {text}"))
        }
    }
}
